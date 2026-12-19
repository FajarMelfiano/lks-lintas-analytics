"""lintas-validate-input: first state of the lintas-pipeline state machine.

Input : {"bucket": "lintas-datalake-<name>", "key": "raw/taps/taps_2026-11.csv", "emr_cluster_id": "j-XXXX"}
Output: the input plus {"validation": {...}}.
Raises InputValidationError (caught by the state machine) when the file is not usable.
"""
import os

import boto3

EXPECTED_HEADER = ["tap_id", "card_id", "card_type", "route_id", "stop_id", "tap_type", "tap_time", "bus_id",
                   "amount"]
MIN_BYTES = int(os.environ.get("MIN_BYTES", "1024"))

s3 = boto3.client("s3")


class InputValidationError(Exception):
    pass


def check_header(first_line):
    cols = [c.strip().lower() for c in first_line.strip().split(",")]
    missing = [c for c in EXPECTED_HEADER if c not in cols]
    return missing


def lambda_handler(event, context):
    bucket, key = event.get("bucket"), event.get("key")
    if not bucket or not key:
        raise InputValidationError("bucket and key are required")
    if not key.startswith("raw/taps/") or not key.endswith(".csv"):
        raise InputValidationError(f"key must be a CSV under raw/taps/, got {key}")
    if not str(event.get("emr_cluster_id", "")).startswith("j-"):
        raise InputValidationError("emr_cluster_id must be an EMR cluster id (j-...)")
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except s3.exceptions.ClientError as exc:
        raise InputValidationError(f"s3://{bucket}/{key} not found") from exc
    size = head["ContentLength"]
    if size < MIN_BYTES:
        raise InputValidationError(f"file too small ({size} bytes)")
    first = s3.get_object(Bucket=bucket, Key=key, Range="bytes=0-1023")["Body"].read().decode("utf-8", "replace")
    missing = check_header(first.splitlines()[0])
    if missing:
        raise InputValidationError(f"missing columns: {', '.join(missing)}")
    return {**event, "validation": {"size_bytes": size, "estimated_rows": size // 72, "status": "VALID"}}
