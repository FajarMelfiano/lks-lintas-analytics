# LintasJatim Analytics Platform

**LKS Jawa Timur 2027 (practice) — Cloud Computing · Modul 3 · EMR and Data Analytics · 5 hours**

End-to-end data and analytics pipeline for the smart-card taps of a (fictional) bus rapid transit operator in East Java. Read the module document for every task.

## Project Structure

```
├── data/                     # Sample datasets (November 2026)
│   ├── routes.csv  stops.csv  fleet.csv
│   └── taps/taps_2026-11.csv # 103 792 raw taps, includes dirty records
├── scripts/
│   ├── glue/lintas_etl_taps.py   # Glue 4.0 ETL job lintas-etl-taps (also runs locally with --local)
│   ├── emr/route_kpi.py          # EMR step: route KPIs + hourly demand
│   ├── emr/od_matrix.py          # EMR step: origin-destination matrix per time band
│   ├── emr/stop_segments.py      # EMR step: Spark MLlib K-Means stop segmentation
│   └── tools/                    # generate_data.py, upload_datalake.sh, stream_taps.py
├── lambda/                   # 4 Lambda functions (Python 3.12)
│   ├── validate-input/  load-redshift/  stream-processor/  analytics-api/
├── stepfunctions/            # lintas-pipeline.asl.json (TODO) + sample inputs
├── sql/                      # redshift_schema.sql, athena_queries.sql
├── frontend/                 # Static dashboard for AWS Amplify
└── tests/                    # pytest (Lambda logic + ETL with local PySpark)
```

## Data Lake Layout (`s3://lintas-datalake-<city>-<name>/`)

| Prefix | Content | Written by |
|--------|---------|------------|
| `raw/taps/` | Raw tap CSV files | you / upload script / Firehose (`raw/stream/`) |
| `raw/reference/` | routes, stops, fleet CSV | you |
| `processed/taps_clean/`, `processed/trips/` | Parquet, partitioned by `service_date` | Glue job |
| `processed/routes/`, `processed/stops/`, `processed/fleet/` | Parquet | Glue job |
| `processed/quality/latest.json` | Data quality report | Glue job |
| `curated/route_kpi/`, `curated/hourly_demand/`, `curated/od_matrix/`, `curated/stop_segments/` | Parquet | EMR steps |
| `scripts/` | Glue and EMR scripts | you |
| `emr-logs/`, `athena-results/` | Logs and query results | EMR / Athena |

## Lambda Functions

| Function | Runtime | Memory | Timeout | Trigger |
|----------|---------|--------|---------|---------|
| `lintas-validate-input` | Python 3.12 | 128 MB | 30 s | Step Functions |
| `lintas-load-redshift` | Python 3.12 | 256 MB | 900 s | Step Functions |
| `lintas-stream-processor` | Python 3.12 | 256 MB | 60 s | Kinesis `lintas-tap-stream` |
| `lintas-analytics-api` | Python 3.12 | 512 MB | 29 s | API Gateway `lintas-analytics-api` |

Environment variables are documented at the top of each `app.py`.

## Run Locally

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt   # Java 17 required for PySpark
.venv/bin/pytest -q tests
.venv/bin/python scripts/glue/lintas_etl_taps.py --local --taps data/taps --ref data --out /tmp/lintas
export PYSPARK_SUBMIT_ARGS="--master local[2] pyspark-shell"
.venv/bin/python scripts/emr/route_kpi.py --input /tmp/lintas/processed --output /tmp/lintas/curated
.venv/bin/python scripts/emr/od_matrix.py --input /tmp/lintas/processed --output /tmp/lintas/curated
.venv/bin/python scripts/emr/stop_segments.py --input /tmp/lintas/processed --output /tmp/lintas/curated
```

Expected local result of the ETL: `{"input_rows": 103792, "duplicates_removed": 1008, "empty_card_id": 518, "invalid_tap_time": 310, "negative_amount": 203, "invalid_card_type": 0, "unknown_stop_id": 308, "clean_rows": 101445, "trips": 49518}`.

## API

Base URL `https://{api-id}.execute-api.us-east-1.amazonaws.com/prod`, header `x-api-key` on every path except `/health`.

```bash
curl $API/health
curl -H "x-api-key: $KEY" "$API/analytics/routes?start_date=2026-11-01&end_date=2026-11-30"
curl -H "x-api-key: $KEY" "$API/analytics/segments?segment=MORNING_COMMUTER"
curl -H "x-api-key: $KEY" "$API/analytics/od?route_id=K1&time_band=PAGI"
curl -H "x-api-key: $KEY" "$API/metrics/realtime?route_id=K1"
curl -X POST -H "x-api-key: $KEY" -d '{"key":"raw/taps/taps_2026-11.csv","emr_cluster_id":"j-XXXX"}' "$API/pipeline/execute"
curl -H "x-api-key: $KEY" "$API/pipeline/status?executionArn=arn:aws:states:..."
```

---

## AWS Academy Learner Lab Notes

1. **EMR 7.x Parallel Steps (`2 × m5.xlarge`, `StepConcurrencyLevel = 3`)**: When submitting three `spark-submit --deploy-mode cluster` steps in parallel (manually or via Step Functions), pass `--driver-memory 1g --executor-memory 2g --executor-cores 1 --conf spark.dynamicAllocation.enabled=false --num-executors 1` (already configured on the `RouteKPI` branch in `stepfunctions/lintas-pipeline.asl.json`) so all three ApplicationMasters and executors fit within the 8 YARN vCores of `2 × m5.xlarge` without deadlocking. Make sure the cluster is launched in **long-running** mode (`KeepJobFlowAliveWhenNoSteps=true` / `--no-auto-terminate`) with 2-hour idle auto-termination.
2. **Amazon Redshift Node Type**: `dc2.large` has been retired in `us-east-1`; as noted in Section 8.1 of the module, select **`ra3.large` (single-node)**.

---

*LKS Jawa Timur 2027 (practice) · Cloud Computing · Modul 3*
