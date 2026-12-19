"""Runs the Glue ETL transformations with local PySpark on a tiny dataset."""
import pytest

pyspark = pytest.importorskip("pyspark")

from conftest import load  # noqa: E402

etl = load("etl", "scripts/glue/lintas_etl_taps.py")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    yield s
    s.stop()


def test_clean_and_trips(spark):
    cols = ["tap_id", "card_id", "card_type", "route_id", "stop_id", "tap_type", "tap_time", "bus_id", "amount"]
    rows = [
        ("T1", "C1", "UMUM", "K1", "K1-01", "IN", "2026-11-02 07:00:00", "B1", "5000"),
        ("T2", "C1", "UMUM", "K1", "K1-05", "OUT", "2026-11-02 07:25:00", "B1", "0"),
        ("T2", "C1", "UMUM", "K1", "K1-05", "OUT", "2026-11-02 07:25:00", "B1", "0"),      # duplicate
        ("T3", "", "UMUM", "K1", "K1-01", "IN", "2026-11-02 08:00:00", "B1", "5000"),       # empty card
        ("T4", "C2", "PELAJAR", "K1", "K1-99", "IN", "2026-11-02 08:00:00", "B1", "2000"),  # unknown stop
        ("T5", "C3", "LANSIA", "K1", "K1-02", "IN", "31/11/2026 25:61", "B1", "0"),         # bad time
        ("T6", "C4", "UMUM", "K1", "K1-02", "IN", "2026-11-02 09:00:00", "B1", "-5000"),    # negative
    ]
    taps = spark.createDataFrame(rows, cols)
    stops = spark.createDataFrame([(f"K1-0{i}", str(i)) for i in range(1, 6)], ["stop_id", "stop_sequence"])
    clean, report = etl.clean_taps(taps, stops)
    assert report["duplicates_removed"] == 1
    assert report["empty_card_id"] == 1
    assert report["invalid_tap_time"] == 1
    assert report["negative_amount"] == 1
    assert report["unknown_stop_id"] == 1
    assert report["clean_rows"] == 2
    trips = etl.build_trips(clean).collect()
    assert len(trips) == 1
    assert trips[0]["stops_travelled"] == 4 and trips[0]["duration_min"] == 25.0
