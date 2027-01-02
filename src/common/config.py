"""Central names so notebooks, pipelines and tests agree.

If CREATE CATALOG is not allowed in your workspace, set CATALOG to your default catalog
and prefix the schema names (see docs/free_edition_checks.md).
"""
CATALOG = "streamscope"
LANDING_SCHEMA = "landing"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

RAW_VOLUME = f"/Volumes/{CATALOG}/{LANDING_SCHEMA}/raw"
SCHEMA_VOLUME = f"/Volumes/{CATALOG}/{LANDING_SCHEMA}/_schemas"
CHECKPOINT_VOLUME = f"/Volumes/{CATALOG}/{LANDING_SCHEMA}/_checkpoints"

# source folder -> bronze table
SOURCES = {
    "viewing_events": f"{CATALOG}.{BRONZE_SCHEMA}.viewing_events",
    "ad_impressions": f"{CATALOG}.{BRONZE_SCHEMA}.ad_impressions",
    "subscriber_changes": f"{CATALOG}.{BRONZE_SCHEMA}.subscriber_changes",
}
