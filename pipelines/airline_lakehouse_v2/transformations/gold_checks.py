from pyspark import pipelines as dp
from pyspark.sql import functions as F

C = "airline_analytics"
FCT         = f"{C}.gold_v2.fct_flights"
DIM_CARRIER = f"{C}.gold_v2.dim_carrier"

CHECKS = {
    "fct_matches_silver":      "fct_rows = silver_rows",
    "daily_agg_matches_fct":   "daily_sum = fct_rows",
    "monthly_agg_matches_fct": "monthly_sum = fct_rows",
    "every_date_in_dim_date":  "orphan_dates = 0",
    "every_airport_in_dim":    "orphan_airports = 0",
}


@dp.materialized_view(
    name=f"{C}.gold_v2.dq_gold_reconciliation",
    comment="One-row reconciliation of Gold against Silver and the date/airport dimensions",
)
@dp.expect_all_or_fail(CHECKS)
def dq_gold_reconciliation():
    return spark.sql(f"""
        WITH fct_dates    AS (SELECT DISTINCT flight_date FROM {FCT}),
             fct_airports AS (SELECT origin AS code FROM {FCT} UNION SELECT dest FROM {FCT})
        SELECT
          (SELECT COUNT(*) FROM {C}.silver_v2.flights)                                    AS silver_rows,
          (SELECT COUNT(*) FROM {FCT})                                                    AS fct_rows,
          (SELECT SUM(flight_count) FROM {C}.gold_v2.agg_daily_carrier_route_performance) AS daily_sum,
          (SELECT SUM(flight_count) FROM {C}.gold_v2.agg_monthly_carrier_performance)     AS monthly_sum,
          (SELECT COUNT(*) FROM fct_dates f
             LEFT ANTI JOIN {C}.gold_v2.dim_date d ON f.flight_date = d.date_key)          AS orphan_dates,
          (SELECT COUNT(*) FROM fct_airports a
             LEFT ANTI JOIN {C}.gold_v2.dim_airport d ON a.code = d.airport_code)          AS orphan_airports
    """)


@dp.materialized_view(
    name=f"{C}.gold_v2.dq_carrier_match_issues",
    comment="Carrier-date pairs that do not match exactly one dim_carrier row. Must be empty.",
)
@dp.expect_or_fail("exactly_one_carrier_match", "matches = 1")
def dq_carrier_match_issues():
    pairs = spark.read.table(FCT).select("carrier_code", "flight_date").distinct()
    dim = spark.read.table(DIM_CARRIER)
    in_range = F.col("flight_date").between(F.col("effective_start"), F.col("effective_end"))
    return (pairs.join(dim, "carrier_code", "left")
            .withColumn("hit", F.when(in_range, 1).otherwise(0))
            .groupBy("carrier_code", "flight_date")
            .agg(F.sum("hit").alias("matches"))
            .where("matches <> 1"))