#!/usr/bin/env bash
# Uploads the datasets and scripts to the data lake bucket.
#   bash scripts/tools/upload_datalake.sh lintas-datalake-<city>-<name>
set -euo pipefail
B="${1:?usage: upload_datalake.sh <bucket>}"
aws s3 cp data/taps/taps_2026-11.csv "s3://$B/raw/taps/taps_2026-11.csv"
for f in routes stops fleet; do aws s3 cp "data/$f.csv" "s3://$B/raw/reference/$f.csv"; done
aws s3 cp scripts/glue/lintas_etl_taps.py "s3://$B/scripts/glue/lintas_etl_taps.py"
aws s3 cp scripts/emr/ "s3://$B/scripts/emr/" --recursive --exclude "*" --include "*.py"
aws s3 ls "s3://$B/" --recursive | head -20
