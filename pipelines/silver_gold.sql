-- Lakeflow Spark Declarative Pipeline (Phases 3-4).
-- NOTE: syntax evolves (APPLY CHANGES is now AUTO CDC; table names may need your catalog/schema).
-- Check each statement against the current Databricks docs before running.
-- Free Edition allows one active pipeline at a time, so Silver and Gold live in ONE pipeline.

-- ---------------------------------------------------------------------------
-- SILVER: viewing events (expectations + de-dup by event_id)
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE streamscope.silver.viewing_events_clean (
  CONSTRAINT has_subscriber EXPECT (subscriber_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT has_event_ts   EXPECT (event_ts IS NOT NULL)      ON VIOLATION DROP ROW,
  CONSTRAINT valid_watch    EXPECT (watch_seconds >= 0)        ON VIOLATION DROP ROW
);

CREATE FLOW viewing_events_flow AS AUTO CDC INTO streamscope.silver.viewing_events_clean
FROM (
  SELECT *, to_timestamp(event_ts) AS event_ts_parsed
  FROM STREAM(streamscope.bronze.viewing_events)
)
KEYS (event_id)
SEQUENCE BY _ingest_ts
COLUMNS * EXCEPT (_source_file, event_ts)
STORED AS SCD TYPE 1;
-- TODO(you): rename event_ts_parsed -> event_ts and derive event_date in a following step.

-- ---------------------------------------------------------------------------
-- QUARANTINE: rows that fail the rules, with a reason code (daily rejection-rate metric)
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE streamscope.silver.viewing_events_quarantine AS
SELECT
  *,
  CASE
    WHEN subscriber_id IS NULL          THEN 'null_subscriber_id'
    WHEN to_timestamp(event_ts) IS NULL THEN 'null_event_ts'
    WHEN watch_seconds < 0              THEN 'negative_watch_seconds'
  END AS quarantine_reason
FROM STREAM(streamscope.bronze.viewing_events)
WHERE subscriber_id IS NULL
   OR to_timestamp(event_ts) IS NULL
   OR watch_seconds < 0;

-- ---------------------------------------------------------------------------
-- SILVER: ad impressions (de-dup by impression_id)
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE streamscope.silver.ad_impressions_clean (
  CONSTRAINT has_subscriber EXPECT (subscriber_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_duration EXPECT (ad_duration_s > 0)         ON VIOLATION DROP ROW
);

CREATE FLOW ad_impressions_flow AS AUTO CDC INTO streamscope.silver.ad_impressions_clean
FROM STREAM(streamscope.bronze.ad_impressions)
KEYS (impression_id)
SEQUENCE BY _ingest_ts
COLUMNS * EXCEPT (_source_file)
STORED AS SCD TYPE 1;

-- ---------------------------------------------------------------------------
-- SILVER: subscriber dimension with history (SCD Type 2)
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE streamscope.silver.dim_subscriber_scd2;

CREATE FLOW subscriber_flow AS AUTO CDC INTO streamscope.silver.dim_subscriber_scd2
FROM STREAM(streamscope.bronze.subscriber_changes)
KEYS (subscriber_id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY seq_ts
COLUMNS * EXCEPT (op, seq_ts, _source_file, _ingest_ts)
STORED AS SCD TYPE 2;

-- ---------------------------------------------------------------------------
-- GOLD: star schema (materialized views)
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW streamscope.gold.dim_content AS
SELECT content_id, title, genre, content_type, release_year
FROM streamscope.bronze.content_catalog;

CREATE OR REFRESH MATERIALIZED VIEW streamscope.gold.dim_subscriber_current AS
SELECT subscriber_id, plan, region, email
FROM streamscope.silver.dim_subscriber_scd2
WHERE __END_AT IS NULL;

CREATE OR REFRESH MATERIALIZED VIEW streamscope.gold.fact_viewing_session AS
SELECT
  subscriber_id,
  content_id,
  channel_id,
  region,
  CAST(event_ts_parsed AS DATE) AS event_date,
  COUNT(*)           AS events,
  SUM(watch_seconds) AS watch_seconds
FROM streamscope.silver.viewing_events_clean
GROUP BY subscriber_id, content_id, channel_id, region, CAST(event_ts_parsed AS DATE);

CREATE OR REFRESH MATERIALIZED VIEW streamscope.gold.fact_ad_impression AS
SELECT
  subscriber_id, content_id, ad_id, region,
  CAST(event_ts AS DATE) AS event_date,
  COUNT(*)                                 AS impressions,
  SUM(CASE WHEN completed THEN 1 ELSE 0 END) AS completed_impressions
FROM streamscope.silver.ad_impressions_clean
GROUP BY subscriber_id, content_id, ad_id, region, CAST(event_ts AS DATE);

-- TODO(you), Phase 4 upgrades:
--   * stateful stream-stream join with watermarks (ad impressions <-> viewing events)
--   * dim_date, dim_channel
--   * daily data-quality metrics (rows dropped, quarantine rate)
