# Airline On-Time Performance Lakehouse

An end-to-end Databricks lakehouse on **148.5M U.S. domestic flights (2004 to Sep 2026)**. Raw files are loaded incrementally into a Lakeflow Declarative Pipeline (Bronze, Silver, Gold) with automated data-quality gates. Results are served through governed views to an AI/BI dashboard and a Genie natural-language agent. A file-triggered Lakeflow Job runs the pipeline, and the whole setup is deployed as code from GitHub Actions.

Built on **Databricks Free Edition** (serverless only). Design rationale and data-quality findings for each phase are in [`docs/design_decisions.md`](docs/design_decisions.md).

![Architecture](docs/Images/architecture_v2.svg)

## Highlights

| Area | What was built | Evidence |
|---|---|---|
| Incremental ingestion | Auto Loader reads only new monthly files, with schema evolution and a `_rescued_data` safety column | One new month: **19s** vs **9m 16s** for the full 210-file load (table processing time) |
| Data quality | 6 hard checks drop and quarantine bad rows, 8 soft checks are counted; the run **fails** if any source file's quarantine rate exceeds **0.5%** | Failure tested by temporarily lowering the limit ([screenshot](docs/Images/dq_threshold_fail_test.png)) |
| Deduplication | Silver is upserted with **AUTO CDC** on `flight_key`, so re-uploaded files update rows instead of duplicating them | Silver v2 matched the v1 notebook build row for row (146,715,805) before new months were added |
| Gold | Materialized views; the fact table and aggregates refresh **incrementally** | Reconciliation and integrity checks fail the run on any mismatch |
| Governance | Row filter (partners see only their airline) and column mask (`tail_number` shown as `****`) | Partner test: 1 carrier visible, 0 unmasked tail numbers ([details](docs/governance.md)) |
| Orchestration | Lakeflow Job with a **file arrival trigger** and failure email | File uploaded 8:49 pm, run started 8:52 pm with no manual action |
| CI/CD | Pipeline and job defined in a Declarative Automation Bundle and deployed by GitHub Actions | Existing resources bound to the bundle, so deploys update in place (0 created, 0 deleted) |

All measurements are in [`docs/performance_log.md`](docs/performance_log.md).

## Data sources

| Source | Coverage | Lands in | Rows |
|---|---|---|---|
| Databricks built-in dataset (`/databricks-datasets/airlines`) | 2004 to 2008 | `bronze.flights_historical` (one-time load) | 35,874,667 |
| BTS TranStats, Reporting Carrier On-Time Performance | 2009 to Sep 2026 | `bronze_v2.flights_recent` (Auto Loader) | 112,651,781 |

BTS has no public API for this data, so monthly files are downloaded locally (`scripts/download_bts_ontime.py`) and uploaded to the `bronze.landing` volume with the Databricks CLI. The upload is what triggers the pipeline.

Column-level documentation: [Bronze](docs/bronze_data_dictionary.md) · [Silver](docs/silver_data_dictionary.md) · [Gold](docs/gold_data_dictionary.md)

## How the pipeline works

**Bronze.** `bronze_v2.flights_recent` is a streaming table fed by Auto Loader. A checkpoint records which files have been read, so each run processes only new files. New columns in future BTS files are added automatically (`addNewColumns`), and values that don't fit the expected type are kept in `_rescued_data` rather than dropped. The historical source is a static 2004 to 2008 table, loaded once.

**Silver.** Both sources are conformed to one schema by a shared helper module (`pipelines/airline_lakehouse_v2/utilities/silver_helpers.py`). Each data-quality check is defined once, as SQL, and drives three things: the pipeline expectations, the quarantine reason codes, and the `_dq_warnings` array kept on every row.
- **Hard checks** (missing date, carrier, route or scheduled departure, origin equals destination, invalid distance): rows are dropped from Silver and written to `silver_v2.flights_quarantine` with reason codes.
- **Soft checks** (for example air time longer than elapsed time, or implausible delays): rows stay in Silver and are flagged.
- **Quarantine-rate alarm:** a check table fails the run if any single source file has more than 0.5% of its rows quarantined. The rate is checked per file, because a fully broken month is only about 0.4% of the whole table and would never trip a table-wide limit.
- **AUTO CDC** upserts valid rows into `silver_v2.flights` by `flight_key`, keeping the latest ingestion.

**Gold.** Materialized views: `fct_flights`, `dim_date` (with U.S. federal holidays, through 2030), `dim_carrier` (time-bounded, because the code `OH` was used by two different airlines), `dim_airport`, and daily and monthly aggregates. Three check tables fail the run if the fact table and aggregates don't reconcile with Silver, if any flight doesn't match exactly one carrier or a known airport, or if an airport code is duplicated.

**Serving and governance.** Dashboards, the Metric View and Genie read from `gold_serving` views, not from the pipeline tables. The views apply a row filter and a column mask, driven by an access table (`governance.user_access`, deny by default). Native filters attached directly to pipeline tables were tested too, but they also filtered the pipeline's own reads, so filtering is applied at the serving layer instead ([why](docs/governance.md)).

## Dashboard and Genie

**AI/BI dashboard** (3 pages, built on the Metric View `gold_serving.mv_carrier_route_performance`):
1. **On-Time Performance Overview:** KPI counters, monthly on-time and cancellation trends, delay causes, month by year heatmap.
2. **Carrier Comparison:** ranked carriers, volume vs on-time scatter, carrier stats table.
3. **Route Analysis:** busiest, best and worst on-time routes, distance vs delay, route stats table.

The dashboard runs with each viewer's own permissions, so the governance rules apply to it. Below, the same dashboard viewed as a Southwest partner: the carrier filter offers only Southwest Airlines.

![Dashboard](docs/Images/Dashboard.png)
![Dashboard as a partner](docs/Images/dashboard_partner_view.png)

**Genie space** ("Airline Flight Performance"): natural-language questions over `gold_serving.fct_flights` and its dimensions, with curated column descriptions, synonyms, instructions and 10 example queries. Its configuration is kept in Git (`genie/`) and applied with `databricks genie update-space`. `scripts/update_genie_space.py` is the one-time script that migrated it to `gold_serving`.

![Genie](docs/Images/Genie.png)

## Key findings

**Data-quality issues caught**
- **10x duplication in the historical source:** per-year counts of about 71M were far above the real volume of about 7M. Deduplicating on the business key reduced 358.7M rows to 35.9M.
- **Air-time defects, 2004 to 2006:** JetBlue and Hawaiian records had uncorrected time-zone offsets. A rule comparing reported air time with elapsed time minus taxi time caught them.
- **Airline code reuse:** `OH` belonged to Comair through 2010 and to PSA Airlines from 2018. The time-bounded `dim_carrier` attributes each flight to the right airline.
- **Hard failures are rare:** 1 row in 148.5M fails a hard check (Southwest flight 935, 2012-07-12, missing scheduled departure). The real defects surfaced in the soft-warning tier.

**What the data shows**
- **2018 volume jump:** a 27% rise in flight counts came from a DOT reporting change (6 carriers and about 40 airports added), not from more traffic. Rates are comparable across 2018; counts are not.
- **2020:** the only year with early arrivals on average (−4.99 minutes), and cancellations of 5.99%, more than 3x any other year, as volume fell 35%.

## Performance work

- **Incremental loading:** one new month runs in 19s at the Bronze table versus 9m 16s for a full reload. A full end-to-end incremental run (Bronze to Gold plus all checks) takes 3m 33s.
- **Finding the real bottleneck:** the Tables view showed Silver at 1m 56s, but most of that was waiting for Bronze. The actual AUTO CDC query took 39.6s, and its query profile showed a scan of the full 147M-row Silver table (4.74 GB) to check for existing keys.
- **MERGE file-pruning experiment:** on identical shallow clones, adding `flight_date` to the match condition cut warm scan time from 4.3s to 1.3 to 1.8s. The first, cold run would have overstated the gain (13.7s), which is why warm runs were compared.

Details and raw numbers: [`docs/performance_log.md`](docs/performance_log.md).

## How to run it

Prerequisites: a Databricks workspace with Unity Catalog, the Databricks CLI (1.30.0) authenticated to it, and Python for the helper scripts.

1. **Catalog, Bronze and historical data (one time):** run the setup and **historical** cells of `notebooks/archive_v1/01_bronze_ingestion`. They create the `airline_analytics` catalog, the `bronze` schema, the `bronze.landing` volume and `bronze.flights_historical`. Skip its BTS cells, which build the retired v1 table. See Known limitations.
2. **v2 schemas:** run `notebooks/00_setup_v2` (creates `bronze_v2`, `silver_v2`, `gold_v2`).
3. **BTS files:** download months with `scripts/download_bts_ontime.py`, unzip them, and upload the CSVs:
   `databricks fs cp <file>.csv dbfs:/Volumes/airline_analytics/bronze/landing/`
4. **Pipeline and job:** `databricks bundle deploy` from the repo root, then run the pipeline once (later runs are triggered by new files).
5. **Governance and semantic layer:** run `notebooks/08_governance` (access table, functions, `gold_serving` views), then `notebooks/06_metric_view`.
6. **Dashboard and Genie:** the dashboard is a file in the Git folder (`dashboard/`). Apply the Genie configuration in `genie/` with `databricks genie update-space <space_id> --serialized-space ...`.

CI/CD: pushing changes to `databricks.yml`, `pipelines/` or the workflow file on `main` runs `.github/workflows/deploy.yml`, which validates and deploys the bundle. It needs two repository secrets: `DATABRICKS_HOST` and `DATABRICKS_TOKEN`.

## Known limitations and future work

- **Historical Bronze is loaded outside the pipeline.** It's static 2004 to 2008 data, loaded once by an archived notebook, so the project can't yet be rebuilt from the bundle alone. Planned: move it into the pipeline as a streaming table that loads once.
- **AUTO CDC key change planned:** switch the Silver keys to `["flight_date", "flight_key"]` so the upsert can skip files outside the new data's dates. Deferred because changing keys forces a full refresh; it will be done together with the item above and measured against the 39.6s / 4.74 GB baseline.
- **Personal access token in CI/CD:** Free Edition has no service principals. The token expires after 90 days and is stored only as a GitHub secret.
- **Governance tested with one user:** the partner role was tested by switching the owner's own role in the access table. Intended production grants are documented in [`docs/governance.md`](docs/governance.md).
- **Dashboard and Genie are outside the bundle:** binding them would recreate them under the bundle's folder with new IDs.
- **Fixed ranking prior:** `on_time_arr_score` uses a prior of 0.8009, the 2004 to Jun 2026 average on-time rate. With newer months the average is 0.8001, so the prior is very slightly out of date.
- **Cosmetic deploy drift:** every deploy reports the job and pipeline as "changed" because of the workspace `parent_path` field; no settings actually change.

## How this project evolved

| | v1 (notebooks) | v2 (current) |
|---|---|---|
| Ingestion | Batch reads with `inferSchema` | Auto Loader, incremental, schema evolution |
| Data quality | Notebook checks, manual reconciliation | Pipeline expectations, quarantine, run-failing checks |
| Deduplication | `row_number()` per year | AUTO CDC upsert |
| Gold | Overwrite in 3-year batches | Incremental materialized views |
| Access | Everyone sees everything | Row filter and column mask on governed views |
| Running it | Manual notebook runs | File-triggered job, bundle, GitHub Actions |

The v1 architecture is kept for reference: [architecture_v1.png](docs/Images/architecture_v1.png). The v1 notebooks are in `notebooks/archive_v1/`.

## Tech stack

Databricks Free Edition (serverless) · Unity Catalog · Delta Lake · Lakeflow Declarative Pipelines (Auto Loader, expectations, AUTO CDC, materialized views) · Lakeflow Jobs · Declarative Automation Bundles · GitHub Actions · PySpark and Spark SQL · Unity Catalog Metric Views · AI/BI Dashboards · Genie · Databricks CLI

## Repository structure

```
airline-data-lakehouse/
├── .github/workflows/deploy.yml        CI/CD: validate and deploy the bundle
├── databricks.yml                      bundle: pipeline and job as code
├── pipelines/airline_lakehouse_v2/
│   ├── transformations/                bronze, silver, gold and check tables
│   └── utilities/silver_helpers.py     conform functions and DQ check definitions
├── notebooks/
│   ├── 00_setup_v2                     schemas
│   ├── 06_metric_view                  semantic layer
│   ├── 07_perf_merge_experiment        MERGE pruning experiment
│   ├── 08_governance                   access table, functions, gold_serving views
│   └── archive_v1/                     original v1 notebooks (01 to 05)
├── dashboard/                          AI/BI dashboard definition
├── genie/                              Genie space configuration
├── scripts/                            BTS download, Genie config update
└── docs/                               design decisions, data dictionaries, governance,
                                        performance log, images
```
