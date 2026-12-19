"""lintas-analytics-api: REST API lintas-analytics-api (stage prod), Lambda proxy integration.

GET  /health                                          no auth
GET  /metrics/realtime?route_id=K1&date=YYYY-MM-DD    DynamoDB lintas-realtime-metrics
GET  /analytics/routes?start_date=&end_date=          Redshift lintas.route_kpi
GET  /analytics/segments?segment=                     Redshift lintas.stop_segments
GET  /analytics/od?route_id=K1&time_band=PAGI         Athena lintas_db.od_matrix (top 20)
POST /pipeline/execute   {"key":"raw/taps/...","emr_cluster_id":"j-..."}   Step Functions
GET  /pipeline/status?executionArn=...
GET  /pipeline/executions?limit=10
"""
import json
import os
import re
import time
from datetime import date, datetime, timezone
from decimal import Decimal

import boto3

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ROUTE_RE = re.compile(r"^K\d{1,2}$")
BANDS = {"PAGI", "SIANG", "SORE", "MALAM"}
SEGMENTS = {"MORNING_COMMUTER", "EVENING_COMMUTER", "ALL_DAY_HUB", "LOW_DEMAND"}


def respond(status, body):
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*",
                    "Access-Control-Allow-Headers": "Content-Type,x-api-key"},
        "body": json.dumps(body, default=lambda o: float(o) if isinstance(o, Decimal) else str(o)),
    }


def now():
    return datetime.now(timezone.utc).isoformat()


# ---------------- Redshift (Data API, synchronous wait)
def redshift_query(sql, params):
    rsd = boto3.client("redshift-data")
    res = rsd.execute_statement(
        ClusterIdentifier=os.environ["REDSHIFT_CLUSTER_ID"], Database=os.environ.get("REDSHIFT_DATABASE", "lintasdb"),
        SecretArn=os.environ["REDSHIFT_SECRET_ARN"], Sql=sql,
        Parameters=[{"name": k, "value": str(v)} for k, v in params.items()] or None,
    ) if params else rsd.execute_statement(
        ClusterIdentifier=os.environ["REDSHIFT_CLUSTER_ID"], Database=os.environ.get("REDSHIFT_DATABASE", "lintasdb"),
        SecretArn=os.environ["REDSHIFT_SECRET_ARN"], Sql=sql)
    for _ in range(60):
        d = rsd.describe_statement(Id=res["Id"])
        if d["Status"] == "FINISHED":
            break
        if d["Status"] in ("FAILED", "ABORTED"):
            raise RuntimeError(d.get("Error"))
        time.sleep(0.5)
    out = rsd.get_statement_result(Id=res["Id"])
    cols = [c["name"] for c in out["ColumnMetadata"]]
    rows = []
    for rec in out["Records"]:
        rows.append({c: next(iter(v.values())) if not v.get("isNull") else None for c, v in zip(cols, rec)})
    return rows


# ---------------- Athena (synchronous wait)
def athena_query(sql):
    ath = boto3.client("athena")
    qid = ath.start_query_execution(QueryString=sql, WorkGroup=os.environ.get("ATHENA_WORKGROUP", "lintas-workgroup"),
                                    QueryExecutionContext={"Database": os.environ.get("GLUE_DATABASE", "lintas_db")}
                                    )["QueryExecutionId"]
    for _ in range(60):
        state = ath.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
        if state == "SUCCEEDED":
            break
        if state in ("FAILED", "CANCELLED"):
            raise RuntimeError(f"athena query {state}")
        time.sleep(0.5)
    res = ath.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    header = [c.get("VarCharValue") for c in res[0]["Data"]]
    return [dict(zip(header, [c.get("VarCharValue") for c in r["Data"]])) for r in res[1:]]


def realtime(qs):
    route = qs.get("route_id", "K1")
    day = qs.get("date") or date.today().isoformat()
    if not ROUTE_RE.match(route) or not DATE_RE.match(day):
        return respond(400, {"error": "route_id must look like K1 and date like YYYY-MM-DD"})
    from boto3.dynamodb.conditions import Key
    table = boto3.resource("dynamodb").Table(os.environ.get("METRICS_TABLE", "lintas-realtime-metrics"))
    items = table.query(KeyConditionExpression=Key("pk").eq(f"ROUTE#{route}") & Key("sk").begins_with(day))["Items"]
    hours = [{"hour": i["sk"][-2:], "taps_in": i.get("taps_in", 0), "taps_out": i.get("taps_out", 0),
              "revenue": i.get("revenue", 0)} for i in items]
    return respond(200, {"route_id": route, "date": day, "hours": hours,
                         "total_taps_in": sum(int(h["taps_in"]) for h in hours),
                         "total_revenue": sum(int(h["revenue"]) for h in hours), "timestamp": now()})


def routes(qs):
    start, end = qs.get("start_date", "2026-11-01"), qs.get("end_date", "2026-11-30")
    if not DATE_RE.match(start) or not DATE_RE.match(end):
        return respond(400, {"error": "dates must be YYYY-MM-DD"})
    rows = redshift_query(
        "SELECT route_id, route_name, SUM(total_trips) AS trips, SUM(revenue) AS revenue, "
        "ROUND(AVG(avg_duration_min), 1) AS avg_duration_min, ROUND(AVG(peak_load_factor_pct), 1) AS peak_load_pct "
        "FROM lintas.route_kpi WHERE service_date BETWEEN :start AND :end "
        "GROUP BY route_id, route_name ORDER BY trips DESC", {"start": start, "end": end})
    return respond(200, {"start_date": start, "end_date": end, "results": rows, "timestamp": now()})


def segments(qs):
    seg = qs.get("segment")
    if seg and seg not in SEGMENTS:
        return respond(400, {"error": "segment must be one of " + ", ".join(sorted(SEGMENTS))})
    sql = ("SELECT stop_id, stop_name, route_id, segment, avg_daily_boardings FROM lintas.stop_segments "
           + ("WHERE segment = :segment " if seg else "") + "ORDER BY avg_daily_boardings DESC LIMIT 60")
    return respond(200, {"results": redshift_query(sql, {"segment": seg} if seg else {}), "timestamp": now()})


def od(qs):
    route, band = qs.get("route_id", "K1"), qs.get("time_band", "PAGI").upper()
    if not ROUTE_RE.match(route) or band not in BANDS:
        return respond(400, {"error": "route_id like K1, time_band one of PAGI, SIANG, SORE, MALAM"})
    rows = athena_query(
        "SELECT origin_name, destination_name, trips, avg_duration_min FROM od_matrix "
        f"WHERE route_id = '{route}' AND time_band = '{band}' ORDER BY trips DESC LIMIT 20")
    return respond(200, {"route_id": route, "time_band": band, "results": rows, "timestamp": now()})


def pipeline_execute(event):
    body = json.loads(event.get("body") or "{}")
    sfn = boto3.client("stepfunctions")
    payload = {"bucket": os.environ["DATALAKE_BUCKET"], "key": body.get("key", "raw/taps/taps_2026-11.csv"),
               "emr_cluster_id": body.get("emr_cluster_id", "")}
    res = sfn.start_execution(stateMachineArn=os.environ["STATE_MACHINE_ARN"], input=json.dumps(payload))
    return respond(202, {"executionArn": res["executionArn"], "startDate": res["startDate"], "status": "RUNNING"})


def pipeline_status(qs):
    arn = qs.get("executionArn")
    if not arn:
        return respond(400, {"error": "executionArn is required"})
    sfn = boto3.client("stepfunctions")
    d = sfn.describe_execution(executionArn=arn)
    hist = sfn.get_execution_history(executionArn=arn, maxResults=200, reverseOrder=False)["events"]
    states = {}
    for e in hist:
        if "stateEnteredEventDetails" in e:
            states[e["stateEnteredEventDetails"]["name"]] = "running"
        elif "stateExitedEventDetails" in e:
            states[e["stateExitedEventDetails"]["name"]] = "success"
    if d["status"] == "FAILED":
        for name, st in states.items():
            if st == "running":
                states[name] = "failed"
    return respond(200, {"executionArn": arn, "status": d["status"], "states": states,
                         "startDate": d["startDate"], "stopDate": d.get("stopDate")})


def pipeline_executions(qs):
    limit = min(int(qs.get("limit", 10)), 50)
    res = boto3.client("stepfunctions").list_executions(stateMachineArn=os.environ["STATE_MACHINE_ARN"],
                                                        maxResults=limit)
    return respond(200, {"executions": [{"executionArn": e["executionArn"], "status": e["status"],
                                         "startDate": e["startDate"]} for e in res["executions"]]})


def lambda_handler(event, context):
    method, path = event.get("httpMethod"), event.get("resource")
    qs = event.get("queryStringParameters") or {}
    try:
        if path == "/health":
            return respond(200, {"status": "healthy", "service": "lintas-analytics-api", "version": "1.0.0",
                                 "timestamp": now()})
        routes_map = {
            ("GET", "/metrics/realtime"): lambda: realtime(qs),
            ("GET", "/analytics/routes"): lambda: routes(qs),
            ("GET", "/analytics/segments"): lambda: segments(qs),
            ("GET", "/analytics/od"): lambda: od(qs),
            ("POST", "/pipeline/execute"): lambda: pipeline_execute(event),
            ("GET", "/pipeline/status"): lambda: pipeline_status(qs),
            ("GET", "/pipeline/executions"): lambda: pipeline_executions(qs),
        }
        handler = routes_map.get((method, path))
        if not handler:
            return respond(404, {"error": f"{method} {path} not found"})
        return handler()
    except Exception as exc:  # noqa: BLE001
        print(json.dumps({"level": "error", "path": path, "error": str(exc)}))
        return respond(500, {"error": "internal server error"})
