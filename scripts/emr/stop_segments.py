"""EMR Spark step 3: stop segmentation with Spark MLlib K-Means.

Every stop is described by its share of boardings in four time bands (PAGI, SIANG, SORE, MALAM)
plus its log-scaled average daily boardings. K-Means (k=4, seed 42) groups the stops;
each cluster gets a readable label from its centroid.

spark-submit stop_segments.py --input .../processed --output .../curated --k 4
Output: curated/stop_segments/ (Parquet)
"""
import argparse

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BANDS = ["pagi", "siang", "sore", "malam"]


def features(trips, stops):
    band = (F.when(F.col("tap_hour").between(5, 8), "pagi")
             .when(F.col("tap_hour").between(9, 14), "siang")
             .when(F.col("tap_hour").between(15, 18), "sore")
             .otherwise("malam"))
    days = trips.select("service_date").distinct().count()
    pivot = (trips.withColumn("band", band).groupBy("origin_stop").pivot("band", BANDS).count().na.fill(0)
                  .withColumnRenamed("origin_stop", "stop_id"))
    total = sum(F.col(b) for b in BANDS)
    df = pivot.withColumn("total", total)
    for b in BANDS:
        df = df.withColumn(f"share_{b}", F.col(b) / F.col("total"))
    df = (df.withColumn("avg_daily_boardings", F.round(F.col("total") / F.lit(days), 1))
            .withColumn("log_volume", F.log1p("avg_daily_boardings")))
    return df.join(stops.select("stop_id", "stop_name", "route_id"), "stop_id")


def label_clusters(model_df):
    """Names each cluster from the mean of its members (not from the random cluster number)."""
    stats = (model_df.groupBy("cluster")
                     .agg(*[F.avg(f"share_{b}").alias(b) for b in BANDS], F.avg("avg_daily_boardings").alias("vol"))
                     .collect())
    labels = {}
    volumes = sorted(r["vol"] for r in stats)
    low_cut = volumes[0]
    for r in stats:
        if r["vol"] == low_cut:
            labels[r["cluster"]] = "LOW_DEMAND"
        elif r["pagi"] >= max(r["siang"], r["sore"], r["malam"]) and r["pagi"] > 0.35:
            labels[r["cluster"]] = "MORNING_COMMUTER"
        elif r["sore"] >= max(r["pagi"], r["siang"], r["malam"]) and r["sore"] > 0.35:
            labels[r["cluster"]] = "EVENING_COMMUTER"
        else:
            labels[r["cluster"]] = "ALL_DAY_HUB"
    mapping = F.create_map(*[x for k, v in labels.items() for x in (F.lit(k), F.lit(v))])
    return model_df.withColumn("segment", mapping[F.col("cluster")])


def segment(trips, stops, k=4):
    df = features(trips, stops)
    cols = [f"share_{b}" for b in BANDS] + ["log_volume"]
    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=cols, outputCol="raw_features"),
        StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True),
        KMeans(k=k, seed=42, featuresCol="features", predictionCol="cluster"),
    ])
    model = pipeline.fit(df)
    out = label_clusters(model.transform(df))
    return out.select("stop_id", "stop_name", "route_id", "cluster", "segment", "avg_daily_boardings",
                      *[F.round(f"share_{b}", 3).alias(f"share_{b}") for b in BANDS])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--k", type=int, default=4)
    a = ap.parse_args()
    spark = SparkSession.builder.appName("lintas-stop-segments").getOrCreate()
    out = segment(spark.read.parquet(f"{a.input}/trips/"), spark.read.parquet(f"{a.input}/stops/"), a.k)
    out.write.mode("overwrite").parquet(f"{a.output}/stop_segments/")
    out.groupBy("segment").count().show()
    spark.stop()


if __name__ == "__main__":
    main()
