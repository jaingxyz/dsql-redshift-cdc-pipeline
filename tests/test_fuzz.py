import base64
import json

import cdc_processor as cp
import firehose_transform as ft
from hypothesis import given, settings
from hypothesis import strategies as st

JSON_SCALAR = (
    st.none()
    | st.booleans()
    | st.integers(min_value=-(10**30), max_value=10**30)
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.text(max_size=64)
)
JSON_VALUE = st.recursive(
    JSON_SCALAR,
    lambda children: (
        st.lists(children, max_size=5)
        | st.dictionaries(st.text(max_size=16), children, max_size=6)
    ),
    max_leaves=15,
)


class _NoopRedshift:
    def __init__(self):
        self.statements = []

    def execute_statement(self, **kw):
        self.statements.append(kw)
        return {"Id": f"stmt-{len(self.statements)}"}

    def describe_statement(self, Id):
        return {"Status": "FINISHED"}


@settings(max_examples=100, deadline=None)
@given(
    rows=st.lists(
        st.fixed_dictionaries(
            {
                "table": st.text(min_size=1, max_size=48),
                "op": st.sampled_from(["c", "d"]),
                "record_id": st.one_of(
                    st.integers(min_value=-1_000_000, max_value=1_000_000),
                    st.text(min_size=1, max_size=48),
                ),
                "row": st.dictionaries(st.text(max_size=16), JSON_SCALAR, max_size=6),
                "commit_ts_ms": st.integers(
                    min_value=cp.MIN_TS_MS, max_value=cp.MAX_TS_MS
                ),
            }
        ),
        min_size=1,
        max_size=15,
    )
)
def test_fuzz_parameterized_insert_never_interpolates_values(rows):
    sql, params = cp._build_parameterized_insert(rows)
    assert len(params) == len(rows) * cp.PARAMS_PER_ROW
    assert sql.count("JSON_PARSE(") == len(rows)
    assert ";" not in sql
    assert "--" not in sql
    for p in params:
        assert isinstance(p["name"], str) and p["name"]
        assert isinstance(p["value"], str)


@settings(max_examples=150, deadline=None)
@given(
    payloads=st.lists(JSON_VALUE, max_size=10),
    raw_blobs=st.lists(st.binary(max_size=64), max_size=5),
)
def test_fuzz_hot_and_cold_lambdas_never_crash_on_arbitrary_inputs(payloads, raw_blobs):
    encoded = [
        base64.b64encode(json.dumps(p).encode("utf-8")).decode("ascii")
        for p in payloads
    ]
    encoded += [base64.b64encode(b).decode("ascii") for b in raw_blobs]
    # Also exercise non-standard JSON constants (NaN / Infinity) if raw_blobs exist
    encoded.append(
        base64.b64encode(b'{"op":"c","after":{"id":1,"v":NaN},"ts_ms":1}').decode(
            "ascii"
        )
    )

    fake = _NoopRedshift()
    orig_redshift = cp.redshift
    cp.redshift = fake
    try:
        hot_res = cp.lambda_handler(
            {"Records": [{"kinesis": {"data": d}} for d in encoded]}, None
        )
    finally:
        cp.redshift = orig_redshift

    assert hot_res["processed"] + hot_res["skipped"] == len(encoded)
    for stmt in fake.statements:
        assert len(stmt["Parameters"]) <= cp.MAX_PARAMS_PER_STATEMENT
        for param in stmt["Parameters"]:
            assert isinstance(param["value"], str)

    cold_res = ft.lambda_handler(
        {"records": [{"recordId": str(i), "data": d} for i, d in enumerate(encoded)]},
        None,
    )
    assert len(cold_res["records"]) == len(encoded)
    assert (
        sum(1 for r in cold_res["records"] if r["result"] == "Ok")
        == hot_res["processed"]
    )
    for rec in cold_res["records"]:
        assert rec["result"] in ("Ok", "Dropped")
        if rec["result"] == "Ok":
            decoded = json.loads(base64.b64decode(rec["data"]))
            assert isinstance(decoded["source_table"], str) and decoded["source_table"]
            assert decoded["operation"] in ("c", "d")
            assert isinstance(decoded["record_id"], str) and decoded["record_id"]
            assert isinstance(decoded["commit_timestamp"], int)
