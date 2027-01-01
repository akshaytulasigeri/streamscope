# Free Edition feature checks (Phase 0)

| # | Check | Result (pass/fail) | Notes |
|---|---|---|---|
| 1 | `CREATE CATALOG streamscope` | | If it fails, use the default catalog and change `src/common/config.py` |
| 2 | Schemas and Volumes created | | |
| 3 | Upload a CSV to a Volume and read it | | |
| 4 | Auto Loader with `availableNow` | | |
| 5 | Create and run a Lakeflow pipeline | | |
| 6 | Delta Sharing available (Catalog > Delta Sharing)? | | |
| 7 | `SELECT * FROM system.access.audit LIMIT 5` | | |
| 8 | Can create a personal access token? Add a second user? | | |
| 9 | Query Profile available? Any Spark UI access? | | |
| 10 | Outbound internet (`curl` a public host)? | | |
