"""Replays taps from the CSV into Kinesis lintas-tap-stream (simulates the bus validators).

    python scripts/tools/stream_taps.py --file data/taps/taps_2026-11.csv --stream lintas-tap-stream \
        --limit 2000 --today
--today rewrites the date of each tap to today so /metrics/realtime shows live numbers.
"""
import argparse
import csv
import json
import time
from datetime import date

import boto3


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", required=True)
    ap.add_argument("--stream", default="lintas-tap-stream")
    ap.add_argument("--limit", type=int, default=2000)
    ap.add_argument("--today", action="store_true")
    ap.add_argument("--region", default="us-east-1")
    a = ap.parse_args()
    kinesis = boto3.client("kinesis", region_name=a.region)
    batch, sent = [], 0
    with open(a.file) as f:
        for row in csv.DictReader(f):
            if not row["tap_time"][:4].isdigit():
                continue
            if a.today:
                row["tap_time"] = date.today().isoformat() + row["tap_time"][10:]
            batch.append({"Data": json.dumps(row).encode(), "PartitionKey": row["route_id"]})
            if len(batch) == 250:
                kinesis.put_records(StreamName=a.stream, Records=batch)
                sent += len(batch)
                batch = []
                print(f"sent {sent}")
                time.sleep(0.2)
            if sent + len(batch) >= a.limit:
                break
    if batch:
        kinesis.put_records(StreamName=a.stream, Records=batch)
        sent += len(batch)
    print(f"done, {sent} records")


if __name__ == "__main__":
    main()
