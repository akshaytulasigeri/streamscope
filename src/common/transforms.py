"""Pure PySpark transformations (unit-testable without Databricks)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def with_parsed_ts(df: DataFrame) -> DataFrame:
    """Parse event_ts to a timestamp and derive event_date."""
    return (df.withColumn("event_ts", F.to_timestamp("event_ts"))
              .withColumn("event_date", F.to_date("event_ts")))


def quarantine_reason():
    """Reason code for a bad viewing event, or NULL if the record is valid."""
    return (F.when(F.col("subscriber_id").isNull(), F.lit("null_subscriber_id"))
             .when(F.col("event_ts").isNull(), F.lit("null_event_ts"))
             .when(F.col("watch_seconds") < 0, F.lit("negative_watch_seconds")))


def split_valid_invalid(df: DataFrame):
    """Return (valid, quarantined). Quarantined rows carry a `quarantine_reason`."""
    parsed = with_parsed_ts(df).withColumn("_reason", quarantine_reason())
    valid = parsed.filter(F.col("_reason").isNull()).drop("_reason")
    invalid = (parsed.filter(F.col("_reason").isNotNull())
                     .withColumnRenamed("_reason", "quarantine_reason"))
    return valid, invalid


def clean_viewing(df: DataFrame) -> DataFrame:
    """Valid rows only, de-duplicated on event_id."""
    valid, _ = split_valid_invalid(df)
    return valid.dropDuplicates(["event_id"])
