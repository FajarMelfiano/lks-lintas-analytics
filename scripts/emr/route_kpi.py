"""EMR Spark step 1: route KPIs and hourly demand.

spark-submit route_kpi.py --input s3://lintas-datalake-<name>/processed --output s3://lintas-datalake-<name>/curated
Outputs (Parquet):
    curated/route_kpi/      one row per route and service_date
    curated/hourly_demand/  one row per route, service_date and hour
"""
import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def route_kpi(trips, routes, fleet):
    capacity = fleet.groupBy("route_id").agg(F.sum("capacity").alias("fleet_capacity"),
                                             F.count("*").alias("buses"))
    hourly = trips.groupBy("route_id", "service_date", "tap_hour").agg(F.count("*").alias("trips"))
    peak_w = Window.partitionBy("route_id", "service_date").orderBy(F.desc("trips"), "tap_hour")
    peak = (hourly.withColumn("rn", F.row_number().over(peak_w)).filter("rn = 1")
                  .select("route_id", "service_date", F.col("tap_hour").alias("peak_hour"),
                          F.col("trips").alias("peak_hour_trips")))
    # peak_load_factor_pct = passengers in the peak hour / seats of the whole fleet of the route
    kpi = (trips.groupBy("route_id", "service_date")
                .agg(F.count("*").alias("total_trips"),
                     F.countDistinct("card_id").alias("unique_riders"),
                     F.sum("fare").alias("revenue"),
                     F.round(F.avg("duration_min"), 1).alias("avg_duration_min"),
                     F.round(F.avg("stops_travelled"), 2).alias("avg_stops"),
                     F.round(F.avg(F.when(F.col("card_type") == "PELAJAR", 1).otherwise(0)) * 100, 1).alias(
                         "student_share_pct"))
                .join(peak, ["route_id", "service_date"])
                .join(capacity, "route_id")
                .join(routes.select("route_id", "route_name", "length_km"), "route_id")
                .withColumn("peak_load_factor_pct",
                            F.round(F.col("peak_hour_trips") / F.col("fleet_capacity") * 100, 1))
                .select("route_id", "route_name", "service_date", "total_trips", "unique_riders", "revenue",
                        "avg_duration_min", "avg_stops", "student_share_pct", "peak_hour", "peak_hour_trips",
                        "buses", "fleet_capacity", "length_km", "peak_load_factor_pct")
           )
    return kpi, hourly


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    a = ap.parse_args()
    spark = SparkSession.builder.appName("lintas-route-kpi").getOrCreate()
    trips = spark.read.parquet(f"{a.input}/trips/")
    routes = spark.read.parquet(f"{a.input}/routes/")
    fleet = spark.read.parquet(f"{a.input}/fleet/")
    kpi, hourly = route_kpi(trips, routes, fleet)
    kpi.write.mode("overwrite").parquet(f"{a.output}/route_kpi/")
    hourly.write.mode("overwrite").parquet(f"{a.output}/hourly_demand/")
    print(f"route_kpi rows: {kpi.count()}, hourly_demand rows: {hourly.count()}")
    spark.stop()


if __name__ == "__main__":
    main()
