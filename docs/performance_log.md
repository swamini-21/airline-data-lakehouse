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

## 3. MERGE file pruning on Silver (flight_key vs flight_date + flight_key)
- Setup: shallow clones of a 147,347,775-row Silver copy (clustered by flight_date, origin);
  same source each run: 608,389 rows (2026-08), all inserts
- Metrics from DESCRIBE HISTORY operationMetrics

| Run | Match condition | Cache | scanTimeMs | executionTimeMs |
|---|---|---|---|---|
| A  | flight_key               | cold | 13,695 | 17,811 |
| A2 | flight_key               | warm |  4,273 |  6,624 |
| B  | flight_date + flight_key | warm |  1,846 |  4,239 |
| B2 | flight_date + flight_key | warm |  1,333 |  3,675 |

- Result: warm-vs-warm, adding flight_date cut scan time ~2.5–3x via file pruning
  on the clustering column. Small sample (1 warm A, 2 warm B).
- Lesson: the cold run (A) overstated the gain; comparing A vs B directly would have claimed ~4x.
- Decision: not applied yet. The saving (~2.5s) is small next to Silver's 1m 56s, and changing
  AUTO CDC keys forces a full refresh. Apply at the next planned full refresh.
- Finding: the MERGE itself is only ~4–7s of Silver's 1m 56s; the remaining time is in reading,
  conforming, expectations and quarantine. Investigate next.

## 5. Automated run via file arrival trigger (Lakeflow Job)
- Job: airline_lakehouse_v2_job → pipeline task (airline_lakehouse_v2)
- Trigger: file arrival on /Volumes/airline_analytics/bronze/landing/
  (wait after last change: 60s; min time between triggers: 60s)
- Test: uploaded 2026-09 BTS file (570,266 rows) at 8:49 pm → job started 8:52 pm (no manual action)
- Run duration: 2m 15s, status succeeded
- Check: bronze 570,266 = silver 570,266 + quarantine 0;
  gold_serving.fct_flights 148,526,430 = 147,956,164 + 570,266