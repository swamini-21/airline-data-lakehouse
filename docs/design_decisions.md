# Design Decisions, Findings & Limitations

Companion document to the main [README](../README.md). Every non-obvious
design choice, data quality finding, and known limitation across all
project phases lives here, organized by phase.

Phases 1–5 describe the original notebook-based build (v1, data through June 2026).
Phase 6 describes the upgrade to a Lakeflow pipeline with governance, orchestration and
CI/CD (v2, current). Where a v1 decision was later replaced, it is marked
**Superseded in v2**. Table names in Phases 1–5 (`silver.flights`, `gold.*`) are the v1
names; the current objects live in `silver_v2`, `gold_v2` and `gold_serving`.

## Phase 1 - Bronze

### Why two sources instead of one continuous dataset

Databricks' built-in sample only covers 1987-2008. Rather than manually
downloading and uploading 22 years of BTS files, the built-in copy covers
the older years for free, and BTS TranStats fills 2009 onward — which also
happens to be the data that makes the project demonstrably "current." The
two sources have real structural differences (see Findings below), which is
itself a realistic data engineering scenario, not a shortcut.

Two Bronze tables are kept deliberately separate, one per source, rather
than merged on ingestion. Medallion architecture principle: Bronze preserves
each source exactly as it landed, with no conforming decisions made yet.
Keeping them separate also made both data quality bugs below far easier to
catch - each table could be sanity-checked against real-world numbers in
isolation. The merge into one unified schema is Silver's job (see Phase 2).

### Getting the recent data (BTS TranStats)

BTS does not offer a public API. Files are hosted at a predictable static
URL pattern and were bulk-downloaded locally, then uploaded to a Unity
Catalog Volume (`airline_analytics.bronze.landing`) via the Databricks CLI -
Free Edition's serverless compute has allowlisted outbound internet access
and cannot reliably reach transtats.bts.gov directly, so this is a manual
landing-zone step by design, not a workaround.

### Data quality findings

Two real issues were found and resolved during Bronze ingestion —
documented here rather than hidden, since catching them is part of the
point:

**1. Historical dataset: ~10x row duplication.**
The built-in `/databricks-datasets/airlines` sample contains identical
records repeated across 10 of its 1,867 part-files. Caught by comparing
per-year row counts (71M/year) against known real-world U.S. domestic
flight volume (7M/year),  a 10x mismatch. Confirmed by finding the exact
same flight records appearing under 10 different `_source_file` paths.
Fixed with `dropDuplicates()` on business key (Year, Month, DayofMonth,
UniqueCarrier, FlightNum, DepTime, Origin, Dest) during ingestion.
Result: 358,747,310 raw rows → 35,874,667 after dedup (90.0% reduction),
now matching real-world scale.

**2. Recent dataset: one file silently dropped during upload.**
A transient `TEMPORARILY_UNAVAILABLE` error during a large CLI bulk-upload
(210 files) caused one file to fail without an obvious downstream error.
Caught by checking `COUNT(DISTINCT _source_file)` against the actual
uploaded file count (209 vs. 210 expected). Re-uploaded and re-ingested;
final count matches exactly (210/210), and the fixed table shows a visible,
realistic dip in 2020 (4,688,354 rows) consistent with the COVID-19 collapse
in air travel - independent confirmation the data reflects reality, not
just internal consistency.

## Phase 2 - Silver

### Purpose

Bronze holds two structurally incompatible sources. The ASA Data Expo
extract (2004–2008) calls an airline `UniqueCarrier`; BTS TranStats
(2009–2026) calls the same thing `Reporting_Airline`. That pattern repeats
across most of the schema, and the two tables differ in width (34 vs 112
columns), typing (INT vs DOUBLE), and available fields.

Without a conformance step, no single query can span 2004–2026. The Silver
layer exists to produce one table - `airline_analytics.silver.flights` -
that can.

Reconciliation against Bronze is exact: 146,715,823 Bronze rows − 17
duplicates − 1 quarantined = 146,715,805. Verified per year via
`unexplained_gap = 0`. (An earlier version of this document said 18 duplicates
and 0 quarantined; the v2 rebuild showed that one of the 18 removed rows was in fact
a quarantined row. See "The quarantine table holds one row" below.)

### Design decisions

**1. Delay flags are derived, never mapped**

The two sources carry different late-flight indicators, and they are not
the same metric:

- Historical: `IsArrDelayed` / `IsDepDelayed` - YES/NO, true for any delay ≥ 1 min
- BTS: `ArrDel15` / `DepDel15` - 0/1, true only for delays ≥ 15 min

Mapping one onto the other would have made 2004-2008 appear roughly twice
as delayed as 2009+, producing an artificial "improvement" at the source
boundary. Both sources do carry signed delay minutes, so `arr_del15` and
`dep_del15` are computed from those on both sides using the BTS 15-minute
definition. The source flags are dropped entirely.

Verification: delay rates across the 2008/2009 source changeover move
22.24% → 19.20% (arrivals 15+ min late) and 1.96% → 1.39% (cancellations),
ordinary year-over-year variation, with no step change at the seam. That
continuity is the evidence the conformance worked.

**2. Two-tier data quality, not all-or-nothing**

Rows failing a hard rule (no date, no carrier, no route, origin =
destination, no scheduled departure, invalid distance) are diverted to
`silver.flights_quarantine` with reason codes. Rows failing a soft rule
(internal inconsistencies that leave the row usable) stay in
`silver.flights` tagged via a `_dq_warnings ARRAY<STRING>` column.

Quarantining everything would have removed ~256K otherwise-usable rows over
the air-time defects alone, and broken row-count reconciliation against
Bronze. The soft tier is where every real defect in this dataset actually
surfaced.

**3. Liquid clustering over partitioning**

`CLUSTER BY (flight_date, origin)`. Databricks now recommends liquid
clustering for all managed tables; it replaces both `PARTITIONED BY` and
`ZORDER`, and clustering keys can be redefined later without rewriting
data. Partitioning by year on a 22-year table would have produced skewed
partitions (2020 is 35% smaller than its neighbours) with no way to change
the scheme afterward.

**4. Idempotent, year-batched writes**

Each year is written independently with
`.option("replaceWhere", f"year = {year}")`, which atomically replaces that
year's rows rather than appending. Any year can be re-run safely, and a
build interrupted partway resumes by restarting the loop at the last year
printed.

**Superseded in v2:** Silver is built by the pipeline with an AUTO CDC upsert by
`flight_key`, which is idempotent per row rather than per year (see Phase 6).

Built pilot-first (2005 + 2019, one year from each source to exercise both
code paths), validated, then backfilled the remaining 20 years. Full build:
~15 minutes of serverless compute for 146.7M rows.

### Findings

**The January 2018 reporting break**

Monthly volume jumps ~27% at 2018-01 with no corresponding change in air
traffic: 5,674,618 flights in 2017 → 7,206,194 in 2018; reporting airports
320 → 358; carriers 12 → 18.

Cause: DOT's Enhancing Airline Passenger Protections III rulemaking lowered
the mandatory reporting threshold from 1.0% to 0.5% of domestic scheduled
passenger revenue effective 2018-01-01, bringing in Allegiant, Endeavor,
Envoy, Mesa, PSA and Republic. The same rule expanded reportable airports
from the top 30 by enplanements to all large, medium, small and non-hub
airports.

Consequence: flight counts and airport counts are not comparable across
2017/2018. Rate metrics are. The rates confirm this - `pct_arr_delayed_15`
moves 18.45 → 19.12 and cancellations 1.46 → 1.62 across the same boundary
where counts jump 27%.

Any Gold-layer volume trend spanning 2018 must annotate the break or
restrict to carriers reporting throughout.

**Air-time defects, 2004-2006**

Root-cause analysis in `notebooks/archive_v1/04_silver_dq_investigation`. Two
unrelated defects, both affecting `AirTime` only.

*JetBlue and Hawaiian, 2004-2006* - uncorrected time-zone offsets. Air time
was derived from raw local wheels-off/wheels-on clock times without
adjusting for the zone change. The error scales with zones crossed: ~160
min on 3-zone transcons (LGB→JFK, OAK→JFK, HNL→LAX), ~103 min on 2-zone
(DEN→JFK), ~41 min on 1-zone (MSY→JFK). Confined to B6 and HA; absent from
2007 onward and from the BTS source.

The defect is directional. Eastbound legs are overstated and trip
`AIRTIME_EXCEEDS_ELAPSED`. Westbound legs are understated by the same
offset, exactly 180 min on 3-zone routes - and can never exceed elapsed
time, so they were invisible to that rule. A second rule,
`AIRTIME_ELAPSED_MISMATCH`, compares air time against implied air time
(`actual_elapsed_min - taxi_out_min - taxi_in_min`) with a 15-min tolerance
and catches both directions. Adding it took 2005 from 24,070 flagged rows
to 48,169 — roughly double, as the round-trip symmetry predicts — while
2019 stayed at zero.

*SkyWest, January-July 2004* - mechanism undetermined. 168,473 rows across
424 routes, average gap 94.4 min. Not the time-zone mechanism: SkyWest is a
regional feeder flying short hops within one or two zones, and a 94-min
error on routes often under 90 min total cannot be an offset.

Not a fixed multiplier either. The ratio of reported to implied air time
holds a stable mean of ~2.18 across all seven months, which initially
suggested a constant, but the distribution spans 1.0 at p05 to 3.40 at p95
with a median of 2.39. A hard floor at exactly 1.0 means a substantial
share of flights are perfectly correct and the rest are corrupted by
varying amounts: a mixture, not a uniform transform. The stable mean was
the average of two populations.

The defect stops abruptly in August 2004 - 23,631 affected rows in July, 57
in August. `ActualElapsedTime` tracks `CRSElapsedTime` normally throughout,
so only `AirTime` is affected.

Consequence for Gold: any metric using `air_time_min` must exclude rows
carrying `AIRTIME_ELAPSED_MISMATCH`, or 2004-2006 averages skew upward.
`actual_elapsed_min`, taxi times and all delay fields are unaffected.

**The quarantine table holds one row, and that is the correct result**

One hard failure across the full build: Southwest flight 935 on 2012-07-12 has
two rows in the BTS source, one complete and one with no scheduled departure time
(`MISSING_SCHEDULED_DEPARTURE`). The complete row is kept in Silver and the broken one
is quarantined. This document originally reported zero hard failures; the v2 rebuild
traced every row and found this one, and confirmed v1 had quarantined it too. Running
the same rules directly against Bronze for 2020-2021 also returned zero failures across
10,683,751 rows.

Both sources are curated federal datasets, not scraped data. The hard rules
are retained as guardrails against future ingestion faults rather than as
remediation for observed problems. Every substantive defect in this dataset
surfaced through the soft-warning tier.

**2020**

Cancellations reach 5.99%, more than triple any other year, while average
arrival delay is -4.99 minutes - the only negative in the 22-year series.
Flights arrived on average five minutes early into empty airports.
Reporting airports rose to 367 while volume fell 35%.

## Phase 3 - Gold Layer

### Purpose

Silver produces one clean, conformed table at flight grain,  but a single
flat table serves BI dashboards and a natural-language query agent poorly
for different reasons. Dashboards run the same handful of aggregate queries
repeatedly and need speed; Genie needs to answer questions no one
anticipated, which requires atomic grain to compose on the fly. Gold
resolves this with a hybrid design: one curated atomic-grain fact table for
Genie, and two pre-aggregated summary tables at different grains for
dashboard performance.

### Design decisions

- **Hybrid atomic + aggregate modeling.** `gold.fct_flights` stays at
  flight grain - curated and renamed for business use, but not
  pre-aggregated - so Genie can compose arbitrary `GROUP BY`/`SUM`/`AVG`
  queries without being limited to groupings decided in advance.
  `gold.agg_daily_carrier_route_performance` (day × carrier × route) and
  `gold.agg_monthly_carrier_performance` (month × carrier) serve dashboard
  trend views without scanning 146.7M rows per refresh.
- **Star schema dimensions** - `dim_date`, `dim_carrier`, `dim_airport` - join to `fct_flights` on natural keys, attaching business-friendly names
  and hierarchies without duplicating them across every fact row.
- **Null vs. zero, made explicit in aggregates.** The five delay-cause
  columns (`carrier_delay_min`, `weather_delay_min`, etc.) are legitimately
  `NULL` at flight grain - populated only for delays of 15+ minutes, per
  BTS convention. At flight grain that's correct. But `SUM()` over an
  all-`NULL` group also returns `NULL`, which in an *aggregate* table reads
  as "unknown" when it should read as "zero delay-cause minutes occurred."
  Both aggregate tables `COALESCE` these sums to `0` to avoid that
  ambiguity.
- **`dim_carrier` is time-bounded, not a flat lookup**, to correctly handle
  a genuine airline-code reuse case (see Findings below). Most carrier
  codes get one open-ended row; `OH` gets two, and joins to `fct_flights`
  require `flight_date BETWEEN effective_start AND effective_end` rather
  than a plain equi-join.
- **`dim_airport` is a role-playing dimension** - one physical table keyed
  by airport code, joined twice (aliased) wherever a query needs both an
  origin and a destination name in the same row.

### Findings

- **Carrier code reuse (`OH`):** Comair → dormant → PSA Airlines.
  Year-range analysis showed `OH` continuously present 2004–2026 with no
  gap, which looked at first like one continuously-operating carrier.
  Cross-checking against `DOT_ID_Reporting_Airline` (BTS's permanent
  carrier identifier, available 2009+) proved otherwise: two distinct DOT
  IDs (`20397`, `20417`) share the `OH` code. Digging into the year-by-year
  breakdown showed the code was actually dormant for seven years (last used
  by Comair in 2010, reassigned to PSA Airlines starting 2018), not a
  continuous handoff. `dim_carrier` models this with two time-bounded rows
  rather than picking one name and silently misattributing years of
  history to the wrong airline.
- **17 airport codes exist only in pre-2009 data.** The 2004-2008 source
  has no city/state/ID metadata, only bare 3-letter codes. Cross-checked
  against the 2009+ source, 17 codes (e.g. `DUT`, `LNY`, `MKK`, `CBM`,
  `RCA`) never reappear, consistent with small regional airports and
  military airfields that stopped being served, or dropped below
  reporting thresholds, after 2008. Rather than leave these with `NULL`
  metadata, they were manually researched and enriched, flagged with
  `data_coverage = 'pre_2009_only'` so the gap stays visible rather than
  silently patched over.

### Tables built and reconciled (v1 build, through June 2026)

Current row counts are in the [Gold data dictionary](gold_data_dictionary.md).

| Table | Grain | Rows |
|---|---|---|
| `gold.fct_flights` | flight | 146,715,805 |
| `gold.dim_date` | day | 8,401 |
| `gold.dim_carrier` | carrier code (time-bounded) | 29 |
| `gold.dim_airport` | airport code | 426 |
| `gold.agg_daily_carrier_route_performance` | day × carrier × route | 52,154,788 |
| `gold.agg_monthly_carrier_performance` | month × carrier | 4,421 |

`gold.fct_flights` reconciles exactly against `silver.flights`
(146,715,805 rows both, including a year-by-year check across all 8
backfill batch boundaries). Both aggregate tables reconcile exactly against
`gold.fct_flights` on flight counts, cancellations, diversions, and
delay-cause minute sums.

## Phase 4 - AI/BI Dashboards

Three published dashboard pages consuming a Unity Catalog Metric View
(`gold.mv_carrier_route_performance`) built on top of
`agg_daily_carrier_route_performance`, rather than wiring dashboard tiles
directly to Gold tables. See [`gold_data_dictionary.md`](gold_data_dictionary.md) for the full
measure/dimension reference. In v2 the Metric View is
`gold_serving.mv_carrier_route_performance`, reading the governed views.

**Why a Metric View:** defining KPIs (on-time %, cancellation rate, etc.)
once in a governed semantic layer means the dashboard and Genie read
identical definitions - they can't silently drift apart the way they could
if each dashboard tile and each Genie query re-implemented the same
aggregation logic independently.

### Design decisions

- **OH code reuse resurfaces in the semantic layer.** The Metric View
  re-applies the same time-bounded join to `dim_carrier` established in
  Gold, exposing a `carrier_name` dimension so Carrier Comparison rankings
  don't merge Comair and PSA Airlines under one `OH` bucket.
- **Small-sample route rankings.** An early version of the "best/worst
  on-time routes" charts surfaced routes with as few as 2-3 total flights,
  producing meaningless 0%/100% extremes. Rather than a hard volume cutoff,
  a Bayesian-shrunk measure (`on_time_arr_score`) pulls low-volume routes
  toward the global average proportionally to sample size - see data
  dictionary for the formula and its carrier-filter limitation.
- **Rollup bugs caught during dashboard build.** Two Gold-layer fields
  (`avg_*_min`, `total_distance_mi`) are correct at their native daily
  grain but produce wrong results if naively re-aggregated further
  (average-of-averages, and distance-conflated-with-volume, respectively).
  Both required flight-weighted formulas in the Metric View.
- **Platform constraint.** Widget-level dashboard filters can only
  reference Metric View dimensions, not measures — a `HAVING`-style volume
  threshold isn't expressible through the no-code filter UI. Worked around
  with the shrinkage measure above instead of a separate filtered SQL
  dataset.

## Known limitations

- Historical data covers only 2004-2008, not the full 1987-2008 available
  in the built-in dataset - scoped down to fit Free Edition's
  compute/storage quota. An intentional, documented gap rather than a
  continuous 1987-2026 timeline.
- Flight counts are not comparable across 2017/2018. A DOT
  reporting-threshold change adds ~27% volume at 2018-01 with no change in
  actual air traffic. Rate metrics remain valid. See Phase 2.
- `air_time_min` is unreliable for 2004-2006, affecting ~256K rows across
  two unrelated source defects. Filter on `AIRTIME_ELAPSED_MISMATCH` before
  aggregating that column.
- Times are local, not UTC. Neither source supplies a timezone, so
  `scheduled_departure_local_ts` carries a misleading `+00:00` suffix. Use
  `crs_elapsed_min` for duration arithmetic.
- 2026 is partial (January-September, 5,298,998 rows as of the September 2026
  load). Exclude from year-over-year volume comparisons.
- Carrier codes are not stable identifiers across 22 years — codes are
  reused and carriers merge.
- Carrier identity resolution depends on data only available 2009+.
  `DOT_ID_Reporting_Airline` - the permanent key used to prove the `OH`
  code-reuse case - doesn't exist in the 2004-2008 historical source. The
  pre-2009 portion of the `OH` fix relies on continuity-of-operation
  reasoning (no DOT ID to confirm against), not a hard key match.
- 17 airport records in `dim_airport` are manually curated, not
  pipeline-derived — sourced from external research rather than BTS data,
  since these airports don't appear in the 2009+ source at all.
- No geographic route map - `dim_airport` lacks latitude/longitude;
  deferred to a future enhancement.
- `on_time_arr_score` uses a fixed global-average prior; carrier-filtered
  views of the best/worst route charts should be treated as directional
  only (see data dictionary).

## Phase 5 - Genie Agent

**Route ranking uses the dashboard's shrinkage formula.** Chosen for true parity with the Route Analysis dashboard page (same
prior weight of 1000 flights, same global average of 0.8009) rather than
a different, simpler rule that would produce different rankings than the
dashboard shows for the same question, see Phase 4 for why the dashboard
uses this formula in the first place.

**10 curated examples, covering both taught patterns and dashboard
parity.** Examples 1-5 cover carrier performance (on-time ranking,
average delay, delay-cause breakdown, cancellation rate, the `OH`
edge case explicitly). Examples 6-10 extend coverage to match each
dashboard page: busiest routes and shrinkage-ranked routes (Route
Analysis), distance-vs-delay pattern (Route Analysis), and delay-cause
and cancellation-rate trends over time (On-Time Performance Overview).


**Configuration exported for version control.** The full Genie Agent
definition - data sources, table and column descriptions, synonyms, General
Instructions, and all 10 Examples - is exported via `databricks genie get-space <space-id>
--include-serialized-space` and committed as
`genie/airline_flight_performance.geniespace.json`. (An earlier version of this document
said table and column descriptions were not captured in the export; they are, inside
`column_configs`. That turned out to matter in v2 — see Phase 6.)

### Testing

Genie was tested against 7 live questions, each chosen to probe
generalization beyond the taught examples rather than repeat them
verbatim:

| # | Question | What it validated |
|---|---|---|
| 1 | Best/worst on-time routes | Applied the shrinkage formula exactly as specified, not a simplified version |
| 2 | Longer flights vs. delay | Used `haul_length` over ad hoc `distance_mi` bucketing, after an instruction-tightening pass (see below) |
| 3 | Cancellation rate by carrier, last year | Correctly included all flights in the denominator - did not over-apply the "exclude cancelled" rule from delay-average examples |
| 4 | On-time % for a specific carrier, last 5 years | Time-bounded carrier join generalized to a carrier that was never affected by code reuse |
| 5 | Busiest routes and their on-time % | Used the `route` convenience column directly |
| 6 | Time of day with the most delays | Used `departure_time_block`, correctly ordered chronologically rather than alphabetically |
| 7 | On-time % trend by year, full history | Correctly excluded cancelled/diverted flights, and surfaced the 2020 pandemic anomaly and the January 2018 reporting-threshold discontinuity unprompted, from the Known anomalies instructions |

All 7 passed on final review. Test 2 initially failed, Genie built a
custom 8-bucket `distance_mi` breakdown instead of using `haul_length`,
even after an instruction was added telling it to default to
`haul_length`. Re-testing in a fresh chat (rather than continuing the
same thread) then produced the correct, instructed behavior - see Known
limitations below for what this revealed.

### Known limitations

- **Within-thread context can override newly saved instructions.**
  Re-asking a question in the same chat thread where Genie had already
  answered it a particular way caused it to repeat its prior approach
  even after General Instructions were updated to specify a different
  one. Testing instruction or example changes must be done in a fresh
  chat - a same-thread retest is not a valid trial of whether an
  instruction change took effect.
- **Genie occasionally overrides an explicit column-preference
  instruction with its own judgment**, even outside the context-carryover
  case above. In the distance-vs-delay case, its self-chosen 8-bucket
  breakdown surfaced a real pattern (a mid-haul delay peak) that the
  instructed 3-category `haul_length` breakdown would have hidden - a
  legitimate case where finer resolution served the question better, at
  the cost of the answer no longer being reproducible in the same way
  across repeated similar questions, or automatically consistent with
  what the dashboard shows for the same grouping.
- **Multi-step (Agent mode) responses are not fully audited.** Several
  test answers chained a second, unrequested query to build out a
  narrative (e.g., a delay-cause-by-time-block breakdown layered on top
  of a simple time-of-day question). Every secondary query spot-checked
  during testing was correct, but Genie's Agent mode can generate
  additional queries beyond the one directly answering the question
  asked, and not every one has been individually reviewed.
- **Written narrative can extend beyond what the query actually shows.**
  Several answers included plausible-sounding causal explanations (e.g.,
  "long-haul flights benefit from more schedule padding," a claim about
  data completeness through a specific month) that are not grounded in
  any column or query result, Genie's synthesis layer generates this
  narrative independently of the SQL it runs. Numbers and charts are
  grounded in real, generated SQL; prose explanations of *why* a pattern
  exists are not, and should be treated as Genie's own reasoning rather
  than a verified finding.
- **Carrier-code-reuse handling for pre-2009 data is inherited from
  Gold**, not something Genie or its instructions add - see Phase 3 and
  the corresponding Known limitation there.

## Phase 6 - v2: Lakeflow pipeline, governance, orchestration and CI/CD

### Purpose

The v1 build proved the data model, but it ran as a sequence of notebooks: every
refresh was a manual full rebuild, data-quality checks were cells a person had to read,
and nothing controlled who could see what. v2 rebuilds the same model as a Lakeflow
Declarative Pipeline that loads only new data, enforces quality automatically, serves
data through governed views, runs itself when a file arrives, and is deployed as code.
Measurements are in [`performance_log.md`](performance_log.md).

### Design decisions

**1. Build v2 next to v1, then switch over.**
The pipeline writes to separate schemas (`bronze_v2`, `silver_v2`, `gold_v2`), so the v1
dashboards and Genie kept working throughout. Each layer was reconciled against v1 before
anything moved: Bronze matched exactly (110,841,156 rows, same columns and types), and
Silver matched once the three new months were set aside (148,526,430 − 1,810,625 =
146,715,805). Only then were the Metric View, dashboard and Genie repointed and the v1
tables dropped.

**2. Auto Loader for BTS, a one-time load for the historical source.**
BTS gains a file every month, so Bronze uses Auto Loader: a checkpoint records which
files were read and each run reads only new ones. `inferColumnTypes` keeps the v1 column
types, and `schemaEvolutionMode = addNewColumns` absorbs future BTS columns. Values that
don't fit the schema go to `_rescued_data`. Every BTS line ends with a trailing comma,
which put an empty `_c109` value into `_rescued_data` for all 110.8M rows; that specific
empty value is now cleared, so a non-NULL `_rescued_data` signals a real problem.
The 2004–2008 source never changes, so it stays a one-time load outside the pipeline.
Trade-off: the project can't yet be rebuilt from the bundle alone (see README, Known
limitations).

**3. Each check written once, as SQL.**
Hard and soft checks are defined in `silver_helpers.py` as SQL failure conditions. The
same text becomes the pipeline expectation (`expect_or_drop` / `expect`), the quarantine
reason code, and the `_dq_warnings` entry, so the three can never disagree. A condition
that evaluates to NULL is treated as a pass, matching v1 so results stayed comparable.

**4. Quarantine-rate alarm measured per file.**
`silver_v2.dq_quarantine_rate_by_file` fails the run if any source file has more than
0.5% of its rows quarantined. A table-wide rate would be useless: an entirely broken
month is about 630K rows, only ~0.4% of the table. The alarm was proven by temporarily
lowering the limit below the one real quarantine rate (1.8 × 10⁻⁶) and confirming the run
failed with the file and rate named in the error.

**5. AUTO CDC replaces `row_number()` deduplication.**
A window function over a whole year can't run on a stream. AUTO CDC upserts by
`flight_key`, keeping the latest `_ingestion_timestamp`, so a file uploaded twice updates
rows instead of duplicating them. Order changed slightly: v1 deduplicated before the
checks, v2 checks first and deduplicates valid rows only. The WN 935 case shows the
effect is the same. Mechanics learned the hard way: AUTO CDC with `once=True` needs a
streaming source, while an append flow with `once=True` needs a batch source.

**6. Gold as materialized views, without a processing timestamp.**
v1's `_gold_processed_at = current_timestamp()` was removed. A non-deterministic column
forces a materialized view to recompute fully on every refresh; without it, `fct_flights`
(148.5M rows) and both aggregates refresh incrementally, which was confirmed in the
pipeline UI. The small dimensions recompute fully, which costs seconds.

**7. Reconciliation as run-failing checks.**
The v1 "do the totals match" cells became check tables that fail the run: fact and
aggregates reconcile with Silver; every flight date exists in `dim_date`; every airport
exists in `dim_airport`; every carrier-date pair matches exactly one `dim_carrier` row; no
airport code is duplicated. The first carrier check, written as one nested SQL query,
reported 134,873 failures inside the pipeline while the same logic in a notebook found
none. Rather than guess why, it was rewritten as a table that lists only the problem
rows, which is both correct and easier to debug when it does fire.

**8. `dim_date` extended to 2030.**
v1 ended the calendar at 2026-12-31, so January 2027 flights would have had no date row.
The `holidays` package is declared as a pipeline dependency.

**9. Governance at the serving layer, not on the pipeline tables.**
Native row filters and column masks were tested on a pipeline-owned table first. They
work for queries, but they also apply to the pipeline's own reads, because the pipeline
runs as its owner: with the owner set to "partner WN", a downstream table built from the
filtered table saw 1 of 29 rows. Production setups avoid this by running the pipeline as a
service principal; Free Edition has none. So the same filter and mask functions are
applied in `gold_serving` views, and every consumer reads those. The dashboard is
published with individual data permissions (credentials not embedded), so each viewer's
own role applies. Details: [`governance.md`](governance.md).

**10. File arrival trigger with a 60-second settle time.**
A Lakeflow Job runs the pipeline when a file lands in `bronze.landing`. Monthly CSVs are
about 270 MB, so the trigger waits 60 seconds after the last change to avoid reading a
half-uploaded file. Observed latency from upload to run start: about 3 minutes. The job
emails the owner on failure.

**11. Bundle that adopts existing resources.**
The pipeline and job were created in the UI first, then bound to the bundle
(`databricks bundle deployment bind`) instead of being recreated, which avoided a second
copy writing to the same tables and avoided a full refresh. Moving to the bundle also
fixed a latent bug: the pipeline's root folder pointed at `transformations/`, which is why
the helper module originally needed a hard-coded `sys.path` line.
The dashboard and Genie space stay outside the bundle: binding the dashboard would have
recreated it under the bundle folder with a new ID and deleted the Git-folder file, and a
bundle-managed Genie space would be a second copy. GitHub Actions deploys on push to
`main`, with the CLI pinned to the same version used locally.

### Findings

- **The real Silver bottleneck was hidden by the UI.** The Tables view reported Silver at
  1m 56s; the query itself took 39.6s, and the rest was waiting for Bronze. Its profile
  showed the AUTO CDC upsert scanning all 147M existing rows (4.74 GB) to check for
  matches, because the key (`flight_key`, a hash) can't be used to skip files.
- **Cold runs mislead.** In the MERGE experiment, the first run took 17.8s cold and 6.6s
  warm with identical inputs. Comparing it with a warm run of the alternative would have
  claimed a 4x speed-up; the fair warm-vs-warm gain was about 2.5–3x on scan time.
- **New months bring new airports.** July to September 2026 added three airports with no
  earlier history, including HEZ (Natchez, MS), first seen in July 2026. The duplicate-code
  check and the airport reconciliation check both cover this automatically.
- **Removing a table from Genie in the UI deletes its descriptions.** Swapping Genie's
  tables from `gold` to `gold_serving` wiped every column description and synonym. They
  were restored from the Git copy of the configuration with `databricks genie
  update-space`, after correcting the table names and a few description errors.

### Known limitations (v2)

Listed in the README under "Known limitations and future work": historical Bronze outside
the pipeline, a planned AUTO CDC key change, a personal access token in CI/CD, governance
tested with one user, the dashboard and Genie outside the bundle, a fixed ranking prior,
and a cosmetic `parent_path` difference reported on every deploy.