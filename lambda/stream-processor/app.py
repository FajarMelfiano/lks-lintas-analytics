"""lintas-stream-processor: Kinesis lintas-tap-stream -> DynamoDB lintas-realtime-metrics.

Each record is a tap event (JSON, same columns as the CSV). Counters are aggregated per
route and hour in memory, then written with one atomic UpdateItem (ADD) per key.
Item key: pk = "ROUTE#<route_id>", sk = "<YYYY-MM-DD>T<HH>"
"""
import base64
import json
import os
import time
from collections import defaultdict

import boto3

TABLE = os.environ.get("METRICS_TABLE", "lintas-realtime-metrics")
TTL_DAYS = int(os.environ.get("TTL_DAYS", "7"))


def aggregate(events):
    agg = defaultdict(lambda: {"taps_in": 0, "taps_out": 0, "revenue": 0, "cards": set()})
    for e in events:
        ts = str(e["tap_time"])
        key = (e["route_id"], f"{ts[:10]}T{ts[11:13]}")
        a = agg[key]
        if e.get("tap_type") == "IN":
            a["taps_in"] += 1
            a["revenue"] += max(int(e.get("amount") or 0), 0)
        else:
            a["taps_out"] += 1
        if e.get("card_id"):
            a["cards"].add(e["card_id"])
    return agg


def lambda_handler(event, context):
    table = boto3.resource("dynamodb").Table(TABLE)
    events, failures = [], []
    for r in event.get("Records", []):
        try:
            events.append(json.loads(base64.b64decode(r["kinesis"]["data"])))
        except (ValueError, KeyError):
            failures.append({"itemIdentifier": r["kinesis"]["sequenceNumber"]})
    expires = int(time.time()) + TTL_DAYS * 86400
    for (route, hour), a in aggregate(events).items():
        table.update_item(
            Key={"pk": f"ROUTE#{route}", "sk": hour},
            UpdateExpression="ADD taps_in :i, taps_out :o, revenue :r SET route_id = :route, expires_at = :e",
            ExpressionAttributeValues={":i": a["taps_in"], ":o": a["taps_out"], ":r": a["revenue"],
                                       ":route": route, ":e": expires},
        )
    return {"batchItemFailures": failures}
