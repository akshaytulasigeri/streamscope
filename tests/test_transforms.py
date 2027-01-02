import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from src.common.transforms import clean_viewing, split_valid_invalid  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    try:
        s = (SparkSession.builder.master("local[1]")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "1")
             .getOrCreate())
    except Exception as e:  # noqa: BLE001  (Java missing etc.)
        pytest.skip(f"Spark not available: {e}")
    yield s
    s.stop()


COLS = ["event_id", "subscriber_id", "watch_seconds", "event_ts"]


def test_split_assigns_reason_codes(spark):
    df = spark.createDataFrame([
        ("e1", 1, 10, "2026-01-01T10:00:00"),
        ("e2", None, 10, "2026-01-01T10:00:00"),
        ("e3", 3, -1, "2026-01-01T10:00:00"),
        ("e4", 4, 10, None),
    ], COLS)
    valid, invalid = split_valid_invalid(df)
    assert valid.count() == 1
    reasons = {r["event_id"]: r["quarantine_reason"] for r in invalid.collect()}
    assert reasons == {"e2": "null_subscriber_id", "e3": "negative_watch_seconds",
                       "e4": "null_event_ts"}


def test_clean_drops_invalid_and_dedups(spark):
    df = spark.createDataFrame([
        ("e1", 1, 10, "2026-01-01T10:00:00"),
        ("e1", 1, 10, "2026-01-01T10:00:00"),   # duplicate
        ("e2", 2, -5, "2026-01-01T10:00:00"),   # invalid
    ], COLS)
    out = clean_viewing(df)
    assert out.count() == 1
    assert "event_date" in out.columns


def test_clean_is_idempotent(spark):
    df = spark.createDataFrame([("e1", 1, 10, "2026-01-01T10:00:00")], COLS)
    once = clean_viewing(df)
    again = clean_viewing(once.withColumn("event_ts", once.event_ts.cast("string")))
    assert once.count() == again.count()
