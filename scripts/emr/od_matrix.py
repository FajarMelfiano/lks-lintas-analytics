"""EMR Spark step 2: origin-destination matrix.

spark-submit od_matrix.py --input s3://lintas-datalake-<name>/processed --output s3://lintas-datalake-<name>/curated
Output: curated/od_matrix/ (Parquet)
time_band: PAGI (05-08), SIANG (09-14), SORE (15-18), MALAM (19-23)
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def od_matrix(trips, stops):
    band = (F.when(F.col("tap_hour").between(5, 8), "PAGI")
             .when(F.col("tap_hour").between(9, 14), "SIANG")
             .when(F.col("tap_hour").between(15, 18), "SORE")
             .otherwise("MALAM"))
    names = stops.select("stop_id", "stop_name")
    od = (trips.withColumn("time_band", band)
               .groupBy("route_id", "origin_stop", "destination_stop", "time_band")
               .agg(F.count("*").alias("trips"), F.round(F.avg("duration_min"), 1).alias("avg_duration_min"))
               .join(names.withColumnRenamed("stop_id", "origin_stop").withColumnRenamed("stop_name", "origin_name"),
                     "origin_stop")
               .join(names.withColumnRenamed("stop_id", "destination_stop")
                          .withColumnRenamed("stop_name", "destination_name"), "destination_stop")
               .select("route_id", "origin_stop", "origin_name", "destination_stop", "destination_name",
                       "time_band", "trips", "avg_duration_min"))
    return od


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    a = ap.parse_args()
    spark = SparkSession.builder.appName("lintas-od-matrix").getOrCreate()
    od = od_matrix(spark.read.parquet(f"{a.input}/trips/"), spark.read.parquet(f"{a.input}/stops/"))
    od.write.mode("overwrite").parquet(f"{a.output}/od_matrix/")
    print(f"od_matrix rows: {od.count()}")
    spark.stop()


if __name__ == "__main__":
    main()
