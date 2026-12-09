from __future__ import annotations

import base64
import os
import sys
from pathlib import Path

import atheris

os.environ.pop("AWS_PROFILE", None)
os.environ.pop("AWS_DEFAULT_PROFILE", None)
os.environ["AWS_CONFIG_FILE"] = "/dev/null"
os.environ["AWS_SHARED_CREDENTIALS_FILE"] = "/dev/null"
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("REDSHIFT_WORKGROUP", "test-wg")
os.environ.setdefault("REDSHIFT_DATABASE", "dev")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app"))

with atheris.instrument_imports():
    import cdc_processor as cp
    import firehose_transform as ft


class _NoopRedshift:
    def execute_statement(self, **_kw):
        return {"Id": "stmt-fuzz"}

    def describe_statement(self, Id):
        return {"Status": "FINISHED"}


cp.redshift = _NoopRedshift()


def test_one_input(data: bytes) -> None:
    b64 = base64.b64encode(data).decode("ascii")
    raw_text = data.decode("latin-1")
    cp.lambda_handler(
        {"Records": [{"kinesis": {"data": b64}}, {"kinesis": {"data": raw_text}}]},
        None,
    )
    ft.lambda_handler(
        {
            "records": [
                {"recordId": "0", "data": b64},
                {"recordId": "1", "data": raw_text},
            ]
        },
        None,
    )


def main() -> None:
    atheris.Setup(sys.argv, test_one_input)
    atheris.Fuzz()


if __name__ == "__main__":
    main()
