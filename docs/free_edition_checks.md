@'
# Databricks Free Edition Feature Checks

Verified on workspace metastore `metastore_aws_us_east_2` (Serverless compute).

| # | Feature / Check | Status | Notes |
|---|---|---|---|
| 1 | Unity Catalog (`CREATE CATALOG streamscope`) | Yes | Custom catalog creation works |
| 2 | Schemas & Managed Volume (`streamscope.landing.raw`) | Yes | Created `landing`, `bronze`, `silver`, `gold` + Volume |
| 3 | Volume UI Upload & `spark.read` | Yes | Read/write to `/Volumes/streamscope/landing/raw` verified |
| 4 | Auto Loader (`cloudFiles` + `availableNow=True`) | Yes | Serverless incremental ingestion works |
| 5 | Lakeflow Declarative Pipelines | Yes | Engine active; requires `STREAM(...)` input for streaming tables (limit: 1 active pipeline) |
| 6 | Delta Sharing | Yes | Open Sharing available after granting metastore share/recipient permissions |
| 7 | System Tables (`system.access.audit`, `system.billing.usage`) | Yes | Queryable |
| 8 | PAT & Second User Access | Yes | Both PAT generation (for CI) and second user invites work |
| 9 | Query Profile vs. Spark UI | Query Profile only | Serverless exposes Query Profile & Query History (no classic Spark UI) |
| 10 | Outbound Internet (`curl -I https://grouplens.org`) | Yes | Outbound HTTPS reachable |
'@ | Set-Content -Path "docs/free_edition_checks.md" -Encoding UTF8
