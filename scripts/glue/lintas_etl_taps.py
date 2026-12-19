"""AWS Glue 4.0 ETL job: lintas-etl-taps

Cleans the raw smart-card taps, pairs every IN tap with its OUT tap into trips and
writes Parquet (partitioned by service_date) to the processed zone of the data lake.

Job parameters (Glue):
    --SOURCE_BUCKET   lintas-datalake-<name>
    --TAPS_PREFIX     raw/taps/
    --REF_PREFIX      raw/reference/
    --DEST_BUCKET     lintas-datalake-<name>
    --GLUE_DATABASE   lintas_db

Local run (plain PySpark, for development):
    python scripts/glue/lintas_etl_taps.py --local --taps data/taps --ref data --out /tmp/lintas
"""
import json
import sys

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

MAX_TRIP_MINUTES = 180
VALID_CARD_TYPES = ["UMUM", "PELAJAR", "LANSIA"]


def clean_taps(taps: DataFrame, stops: DataFrame):
    """Returns (clean dataframe, data quality report dict)."""
    total = taps.count()
    df = taps.dropDuplicates()
    after_dupes = df.count()

    df = (df.withColumn("card_id", F.trim("card_id"))
            .withColumn("tap_ts", F.to_timestamp("tap_time", "yyyy-MM-dd HH:mm:ss"))
            .withColumn("amount", F.col("amount").cast("int")))
    rules = {
        "empty_card_id": F.col("card_id").isNull() | (F.col("card_id") == ""),
        "invalid_tap_time": F.col("tap_ts").isNull(),
        "negative_amount": F.col("amount") < 0,
        "invalid_card_type": ~F.col("card_type").isin(VALID_CARD_TYPES),
    }
    report = {"input_rows": total, "duplicates_removed": total - after_dupes}
    for name, cond in rules.items():
        report[name] = df.filter(cond).count()
        df = df.filter(~cond)

    known = stops.select("stop_id", F.col("stop_sequence").cast("int").alias("stop_sequence"))
    before_join = df.count()
    df = df.join(F.broadcast(known), "stop_id", "inner")
    report["unknown_stop_id"] = before_join - df.count()

    df = (df.withColumn("service_date", F.to_date("tap_ts"))
            .withColumn("tap_hour", F.hour("tap_ts"))
            .select("tap_id", "card_id", "card_type", "route_id", "stop_id", "stop_sequence",
                    "tap_type", "tap_ts", "service_date", "tap_hour", "bus_id", "amount"))
    report["clean_rows"] = df.count()
    return df, report


def build_trips(clean: DataFrame) -> DataFrame:
    """Pairs each IN tap with the next OUT tap of the same card on the same route and day."""
    w = Window.partitionBy("card_id", "route_id", "service_date").orderBy("tap_ts")
    df = (clean.withColumn("next_type", F.lead("tap_type").over(w))
               .withColumn("next_stop", F.lead("stop_id").over(w))
               .withColumn("next_seq", F.lead("stop_sequence").over(w))
               .withColumn("next_ts", F.lead("tap_ts").over(w)))
    trips = (df.filter((F.col("tap_type") == "IN") & (F.col("next_type") == "OUT"))
               .withColumn("duration_min",
                           F.round((F.col("next_ts").cast("long") - F.col("tap_ts").cast("long")) / 60.0, 1))
               .filter((F.col("duration_min") > 0) & (F.col("duration_min") <= MAX_TRIP_MINUTES))
               .select(
                   F.col("tap_id").alias("trip_id"), "card_id", "card_type", "route_id", "bus_id",
                   F.col("stop_id").alias("origin_stop"), F.col("next_stop").alias("destination_stop"),
                   F.abs(F.col("next_seq") - F.col("stop_sequence")).alias("stops_travelled"),
                   F.col("tap_ts").alias("start_ts"), F.col("next_ts").alias("end_ts"),
                   "duration_min", F.col("amount").alias("fare"), "tap_hour", "service_date"))
    return trips


def run(spark, taps_path, ref_path, out_path, write_dq):
    taps = spark.read.option("header", True).csv(taps_path)
    stops = spark.read.option("header", True).csv(f"{ref_path}/stops.csv")
    clean, report = clean_taps(taps, stops)
    trips = build_trips(clean)
    report["trips"] = trips.count()
    (clean.write.mode("overwrite").partitionBy("service_date").parquet(f"{out_path}/processed/taps_clean/"))
    (trips.write.mode("overwrite").partitionBy("service_date").parquet(f"{out_path}/processed/trips/"))
    for ref in ("routes", "stops", "fleet"):
        (spark.read.option("header", True).option("inferSchema", True).csv(f"{ref_path}/{ref}.csv")
              .write.mode("overwrite").parquet(f"{out_path}/processed/{ref}/"))
    write_dq(json.dumps(report, indent=2))
    print(json.dumps(report))
    return report


def main_glue():
    import boto3
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_BUCKET", "TAPS_PREFIX", "REF_PREFIX",
                                         "DEST_BUCKET", "GLUE_DATABASE"])
    glue = GlueContext(SparkContext.getOrCreate())
    spark = glue.spark_session
    job = Job(glue)
    job.init(args["JOB_NAME"], args)

    def write_dq(text):
        boto3.client("s3").put_object(Bucket=args["DEST_BUCKET"], Key="processed/quality/latest.json",
                                      Body=text.encode(), ContentType="application/json")

    run(spark,
        f"s3://{args['SOURCE_BUCKET']}/{args['TAPS_PREFIX']}",
        f"s3://{args['SOURCE_BUCKET']}/{args['REF_PREFIX'].rstrip('/')}",
        f"s3://{args['DEST_BUCKET']}",
        write_dq)
    job.commit()


def main_local(argv):
    import argparse
    import os
    ap = argparse.ArgumentParser()
    ap.add_argument("--local", action="store_true")
    ap.add_argument("--taps", required=True)
    ap.add_argument("--ref", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    spark = SparkSession.builder.master("local[2]").appName("lintas-etl-local").getOrCreate()

    def write_dq(text):
        os.makedirs(f"{a.out}/processed/quality", exist_ok=True)
        with open(f"{a.out}/processed/quality/latest.json", "w") as f:
            f.write(text)

    run(spark, a.taps, a.ref, a.out, write_dq)
    spark.stop()


if __name__ == "__main__":
    if "--local" in sys.argv:
        main_local(sys.argv[1:])
    else:
        main_glue()
