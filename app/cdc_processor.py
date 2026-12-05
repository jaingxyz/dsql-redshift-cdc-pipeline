"""
CDC processor Lambda for the e-commerce sample app.

Reads CDC events from a Kinesis Data Stream populated by Aurora DSQL CDC
and appends them to the Redshift `cdc_events` log table. Downstream views
(orders_current, customers_current, etc.) materialize current state from
this append-only log.

Design choices:
  * Append-only writes: safe under unordered/duplicate delivery.
  * Single target table for all source tables: SUPER column absorbs schema
    variation. New source tables work with zero code changes.
  * c / d only in preview: both INSERT and UPDATE arrive as "c". Current
    state is reconstructed downstream via ROW_NUMBER() over commit_timestamp.
  * Parameterized SQL: all CDC values pass through Redshift Data API named
    parameters (no string concatenation). Robust against unusual values in
    source data and the standard defense against SQL injection.
  * Chunking: the Redshift Data API caps a single execute_statement at
    200 parameters. With 5 parameters per row, we chunk rows into batches
    of 40 to stay safely below the limit even if the Kinesis event source
    delivers full batches of 100 records.
  * Synchronous status check: execute_statement is async and returns a
    statement Id immediately. We poll describe_statement until each chunk
    reaches FINISHED, so any FAILED/ABORTED status raises a real Lambda
    error and the Kinesis event source mapping retries the batch instead
    of silently checkpointing past lost data.
  * Poison-record handling: malformed payloads (missing op, missing PK,
    missing timestamp, undecodable data) are counted as `skipped` and
    logged at WARNING. They do not advance to the SQL submission step.

Environment variables:
  REDSHIFT_WORKGROUP        serverless workgroup name (e.g. "default-workgroup")
  REDSHIFT_DATABASE         database name (e.g. "dev")
  ROWS_PER_CHUNK            optional override for rows-per-statement (default 40)
  STATEMENT_POLL_TIMEOUT_S  optional cap on per-chunk poll wait (default 25s)
"""

import base64
import binascii
import json
import logging
import os
import time

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

redshift = boto3.client("redshift-data")

WORKGROUP = os.environ["REDSHIFT_WORKGROUP"]
DATABASE = os.environ["REDSHIFT_DATABASE"]

PARAMS_PER_ROW = 5
MAX_PARAMS_PER_STATEMENT = 200
ROWS_PER_CHUNK = int(
    os.environ.get("ROWS_PER_CHUNK", str(MAX_PARAMS_PER_STATEMENT // PARAMS_PER_ROW))
)
STATEMENT_POLL_TIMEOUT_S = int(os.environ.get("STATEMENT_POLL_TIMEOUT_S", "25"))

# Valid year 0001..9999 millisecond epoch bounds so malformed timestamps never
# overflow Redshift BIGINT.
MIN_TS_MS = -62_135_596_800_000
MAX_TS_MS = 253_402_300_799_000


def _sanitize_log(value: object) -> str:
    return str(value).replace("\r", "\\r").replace("\n", "\\n")[:64]


def _reject_json_constant(constant: str):
    raise ValueError(f"Non-standard JSON constant: {constant}")


def _is_valid_record_id(record_id: object) -> bool:
    if record_id is None or isinstance(record_id, (bool, dict, list)):
        return False
    return str(record_id) != ""


def _parse_ts_ms(ts_ms: object) -> int | None:
    if ts_ms is None or isinstance(ts_ms, bool):
        return None
    if isinstance(ts_ms, float):
        if not ts_ms.is_integer():
            return None
        val = int(ts_ms)
    elif isinstance(ts_ms, (int, str)):
        try:
            val = int(ts_ms)
        except ValueError:
            return None
    else:
        return None
    if not (MIN_TS_MS <= val <= MAX_TS_MS):
        return None
    return val


def _row_for_op(payload: object):
    """Extract (op, row_dict) from a CDC payload, or None if unprocessable."""
    if not isinstance(payload, dict):
        logger.warning("Skipping non-object payload: %s", type(payload).__name__)
        return None
    op = payload.get("op")
    if op == "c":
        row = payload.get("after")
    elif op == "d":
        row = payload.get("before")
    else:
        logger.warning("Skipping unknown op: %s", _sanitize_log(op))
        return None
    if not isinstance(row, dict) or not row:
        # A 'd' event with no `before` block has no PK to tombstone with;
        # a 'c' event with no `after` is malformed. Treat both as poison.
        logger.warning("Skipping op=%s with empty or non-object row payload", op)
        return None
    return (op, row)


def _build_parameterized_insert(rows: list[dict]) -> tuple[str, list[dict]]:
    """
    Build a multi-row INSERT statement with Redshift Data API named parameters.

    Returns (sql_string, parameters_list).
    """
    value_clauses = []
    parameters = []

    for i, r in enumerate(rows):
        # CAST(:ts AS BIGINT) is required: the Redshift Data API type-infers
        # numeric parameters as INTEGER, but DSQL CDC commit timestamps are
        # millisecond-since-epoch (13 digits) and overflow INT4. Dividing
        # by 1000.0 (not 1000) preserves sub-second precision in
        # commit_timestamp; integer division would truncate to whole seconds.
        value_clauses.append(
            f"(:t{i}, :op{i}, :id{i}, JSON_PARSE(:d{i}), "
            f"TIMESTAMP 'epoch' + CAST(:ts{i} AS BIGINT) / 1000.0 * INTERVAL '1 second')"
        )
        parameters.extend(
            [
                {"name": f"t{i}", "value": r["table"]},
                {"name": f"op{i}", "value": r["op"]},
                {"name": f"id{i}", "value": str(r["record_id"])},
                {"name": f"d{i}", "value": json.dumps(r["row"])},
                {"name": f"ts{i}", "value": str(r["commit_ts_ms"])},
            ]
        )

    sql = (
        "INSERT INTO cdc_events "
        "(source_table, operation, record_id, event_data, commit_timestamp) "
        f"VALUES {', '.join(value_clauses)}"
    )
    return sql, parameters


def _chunked(items: list, size: int):
    """Yield successive `size`-sized chunks from `items`."""
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _await_statement(statement_id: str) -> None:
    """Poll describe_statement until FINISHED; raise on FAILED/ABORTED/timeout."""
    deadline = time.monotonic() + STATEMENT_POLL_TIMEOUT_S
    delay = 0.2
    while True:
        resp = redshift.describe_statement(Id=statement_id)
        status = resp.get("Status")
        if status == "FINISHED":
            return
        if status in ("FAILED", "ABORTED"):
            raise RuntimeError(
                f"Redshift statement {statement_id} ended in {status}: "
                f"{resp.get('Error', '<no error message>')}"
            )
        if time.monotonic() > deadline:
            raise RuntimeError(
                f"Redshift statement {statement_id} did not finish within "
                f"{STATEMENT_POLL_TIMEOUT_S}s (last status={status})"
            )
        time.sleep(delay)
        delay = min(delay * 2, 1.0)


def lambda_handler(event, context):
    rows = []
    skipped = 0

    records = event.get("Records") if isinstance(event, dict) else None
    for record in records if isinstance(records, list) else []:
        try:
            raw = base64.b64decode(record["kinesis"]["data"])
            payload = json.loads(raw, parse_constant=_reject_json_constant)
        except (KeyError, TypeError, ValueError, binascii.Error) as e:
            logger.error("Failed to decode record: %s", _sanitize_log(e))
            skipped += 1
            continue

        result = _row_for_op(payload)
        if not result:
            skipped += 1
            continue
        op, row = result

        record_id = row.get("id")
        ts_ms = _parse_ts_ms(payload.get("ts_ms"))
        if not _is_valid_record_id(record_id) or ts_ms is None:
            # Skip rows without a valid PK or commit timestamp rather than
            # inserting record_id='' or failing the Redshift batch.
            logger.warning(
                "Skipping op=%s payload - valid_id=%s valid_ts=%s",
                op,
                _is_valid_record_id(record_id),
                ts_ms is not None,
            )
            skipped += 1
            continue

        raw_source = payload.get("source")
        table = raw_source.get("table") if isinstance(raw_source, dict) else None
        source_table = table if isinstance(table, str) and table else "unknown"
        rows.append(
            {
                "table": source_table,
                "op": op,
                "record_id": record_id,
                "row": row,
                "commit_ts_ms": ts_ms,
            }
        )

    if not rows:
        logger.info("No processable records (skipped=%d)", skipped)
        return {"processed": 0, "skipped": skipped}

    statement_ids = []
    chunks = list(_chunked(rows, ROWS_PER_CHUNK))
    for chunk_index, chunk in enumerate(chunks):
        sql, parameters = _build_parameterized_insert(chunk)
        try:
            response = redshift.execute_statement(
                WorkgroupName=WORKGROUP,
                Database=DATABASE,
                Sql=sql,
                Parameters=parameters,
            )
            statement_id = response["Id"]
            statement_ids.append(statement_id)
            _await_statement(statement_id)
        except Exception:
            # Re-raise so Kinesis event source mapping retries the batch
            # (with BisectBatchOnFunctionError isolating the bad records).
            # `submitted_chunks` lets the operator see in CloudWatch logs
            # how many chunks already landed so they can reason about
            # potential duplicates on retry.
            logger.exception(
                "Chunk %d/%d failed (already-submitted statement_ids=%s)",
                chunk_index + 1,
                len(chunks),
                statement_ids,
            )
            raise

    logger.info(
        "Wrote %d rows in %d chunks to Redshift (skipped=%d)",
        len(rows),
        len(statement_ids),
        skipped,
    )
    return {
        "processed": len(rows),
        "skipped": skipped,
        "chunks": len(statement_ids),
        "statement_ids": statement_ids,
    }
