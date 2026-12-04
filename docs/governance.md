# Governance: row filtering and column masking

## Scenario
- Analysts see all flights and real tail numbers.
- Airline partners see only their own carrier's flights; tail numbers are masked (`****`).
- Users not listed in the access table see no rows (deny by default).

## Design
- `governance.user_access`: maps user → role (`analyst` / `partner`) → carrier.
- `governance.carrier_row_filter(carrier)` and `governance.mask_tail_number(tail)`: SQL functions.
- `gold_serving.*`: views over `gold_v2` that apply both functions. Dashboards, the Metric View
  and Genie read from `gold_serving`.

## Why views instead of filters attached to the Gold tables
Tested native row filters/masks on a pipeline-owned materialized view: they work, but they also
apply to the pipeline's own reads (the pipeline runs as its owner). With the owner set to
"partner WN", a downstream table built from the filtered table saw 1 of 29 rows. Production
setups avoid this by running the pipeline as a service principal with full access; Free Edition
has no service principals, so filtering is applied at the serving layer instead.

## Verification (owner switched to partner WN)
| Check | Result |
|---|---|
| Rows visible in gold_serving.fct_flights | 27,472,644 (= all WN rows in gold_v2) |
| Distinct carriers visible | 1 |
| Unmasked tail numbers | 0 |

## Intended production grants (not testable with one user)
GRANT USE SCHEMA, SELECT ON SCHEMA airline_analytics.gold_serving TO `partners`;
-- No grants on gold_v2 / silver_v2 / bronze_v2 for partners.