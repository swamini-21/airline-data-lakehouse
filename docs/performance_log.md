# Performance Log

## 1. Incremental ingestion with Auto Loader (Bronze)
- Table: bronze_v2.flights_recent (Lakeflow pipeline, serverless, Free Edition)

| Run | Files | Rows processed | Table duration | Total pipeline duration |
|---|---|---|---|---|
| Full refresh | 210 | 110,841,156 | 9m 16s | 13m 8s |
| Incremental (2026-07) | 1 | 631,970 | 19s | 28s |

- Check: 111,473,126 total = 110,841,156 + 631,970; rescued rows = 0
- Total pipeline duration includes startup and setup time

## 2. End-to-end incremental run (one new month, all layers)
- Run: 2026-08 BTS file (608,389 rows) through Bronze → Silver → Gold → DQ checks
- Total pipeline duration: 3m 33s

| Layer | Table | Duration | Refresh type |
|---|---|---|---|
| Bronze | flights_recent (Auto Loader) | 21s | new file only |
| Silver | flights (AUTO CDC upsert into 147M rows) | 1m 56s | incremental merge |
| Gold | fct_flights | 7s | Incremental |
| Gold | agg_daily_carrier_route_performance | 11s | Incremental |
| Gold | agg_monthly_carrier_performance | 11s | Incremental |
| Gold | dim_airport / dim_carrier / dim_date | 12s / 5s / 5s | Full recompute (small) |

- Check: bronze 608,389 = silver 608,389 + quarantine 0; fct_flights 147,956,164 = 147,347,775 + 608,389
- Observation: Silver upsert is the bottleneck (55% of runtime) → target for performance experiment #3