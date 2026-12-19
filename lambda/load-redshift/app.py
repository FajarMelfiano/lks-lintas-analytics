"""lintas-load-redshift: loads the curated Parquet datasets into Amazon Redshift with the Data API.

Environment:
    REDSHIFT_CLUSTER_ID   lintas-redshift
    REDSHIFT_DATABASE     lintasdb
    REDSHIFT_SECRET_ARN   ARN of lintas/redshift/credentials
    REDSHIFT_IAM_ROLE     ARN of LabRole (used by COPY to read S3)
    DATALAKE_BUCKET       lintas-datalake-<name>
"""
import os
import time

import boto3

TABLES = ["route_kpi", "hourly_demand", "stop_segments", "od_matrix"]
rsd = boto3.client("redshift-data")


def build_statements(bucket, role):
    stmts = []
    for t in TABLES:
        stmts.append(f"TRUNCATE lintas.{t};")
        stmts.append(f"COPY lintas.{t} FROM 's3://{bucket}/curated/{t}/' IAM_ROLE '{role}' FORMAT AS PARQUET;")
    stmts.append("INSERT INTO lintas.load_audit (loaded_at, source) VALUES (GETDATE(), 'lintas-pipeline');")
    return stmts


def wait(statement_id, timeout=600):
    start = time.time()
    while True:
        d = rsd.describe_statement(Id=statement_id)
        if d["Status"] == "FINISHED":
            return d
        if d["Status"] in ("FAILED", "ABORTED"):
            raise RuntimeError(d.get("Error", d["Status"]))
        if time.time() - start > timeout:
            raise TimeoutError(statement_id)
        time.sleep(3)


def lambda_handler(event, context):
    stmts = build_statements(os.environ["DATALAKE_BUCKET"], os.environ["REDSHIFT_IAM_ROLE"])
    res = rsd.batch_execute_statement(
        ClusterIdentifier=os.environ["REDSHIFT_CLUSTER_ID"],
        Database=os.environ.get("REDSHIFT_DATABASE", "lintasdb"),
        SecretArn=os.environ["REDSHIFT_SECRET_ARN"],
        Sqls=stmts,
        StatementName="lintas-load-curated",
    )
    done = wait(res["Id"])
    return {**event, "redshift_load": {"statement_id": res["Id"], "status": done["Status"],
                                       "statements": len(stmts)}}
