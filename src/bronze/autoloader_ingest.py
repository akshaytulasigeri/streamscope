# Databricks notebook source
# Phase 2: Bronze ingestion with Auto Loader (cloudFiles) and schema evolution.
#
# Run for each source by changing the `source` widget:
#   viewing_events | ad_impressions | subscriber_changes
#
# Schema-evolution demo: run with batches 1-3 in the Volume, then add batch 4 (new `device_os`
# column) and run again. With addNewColumns the stream stops once when it detects the new column;
# simply re-run (or let a Workflows retry do it). Screenshot both runs for docs/evidence/.

# COMMAND ----------
import sys

sys.path.append("/Workspace/Users/akshayt55555@gmail.com/streamscope")   # adjust to your Git folder
from pyspark.sql import functions as F

from src.common import config as cfg

dbutils.widgets.dropdown("source", "viewing_events", list(cfg.SOURCES.keys()))
source = dbutils.widgets.get("source")
target = cfg.SOURCES[source]

# COMMAND ----------
reader = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "json")
          .option("cloudFiles.schemaLocation", f"{cfg.SCHEMA_VOLUME}/{source}")
          .option("cloudFiles.inferColumnTypes", "true")
          .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
          .load(f"{cfg.RAW_VOLUME}/{source}/"))

enriched = (reader
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path")))

# COMMAND ----------
# availableNow: process everything currently in the folder, then stop (works on serverless).
(enriched.writeStream
    .option("checkpointLocation", f"{cfg.CHECKPOINT_VOLUME}/{source}")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(target)
    .awaitTermination())

# COMMAND ----------
display(spark.sql(f"DESCRIBE TABLE {target}"))
display(spark.sql(f"SELECT COUNT(*) AS rows FROM {target}"))
