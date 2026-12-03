# Performance Log

## 1. Incremental ingestion with Auto Loader (Bronze)
- Table: bronze_v2.flights_recent (Lakeflow pipeline, serverless, Free Edition)

| Run | Files | Rows processed | Table duration | Total pipeline duration |
|---|---|---|---|---|
| Full refresh | 210 | 110,841,156 | 9m 16s | 13m 8s |
| Incremental (2026-07) | 1 | 631,970 | 19s | 28s |

- Check: 111,473,126 total = 110,841,156 + 631,970; rescued rows = 0
- Total pipeline duration includes startup and setup time