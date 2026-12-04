# TODO (next full refresh): use keys=["flight_date", "flight_key"]; see docs/performance_log.md #3

import sys
sys.path.append("/Workspace/Users/ssontakke087@gmail.com/aviation-performance/pipelines/airline_lakehouse_v2")
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.silver_helpers import (
    conform_recent, conform_historical, SILVER_COLUMNS,
    HARD_CHECKS, SOFT_CHECKS, as_expectations, reason_array,
)

BRONZE_RECENT     = "airline_analytics.bronze_v2.flights_recent"
BRONZE_HISTORICAL = "airline_analytics.bronze.flights_historical"
SILVER            = "airline_analytics.silver_v2.flights"
QUARANTINE        = "airline_analytics.silver_v2.flights_quarantine"


def _prepare(df):
    """Tag each row with soft warnings and hard error codes."""
    return (df
            .withColumn("_dq_warnings", reason_array(SOFT_CHECKS))
            .withColumn("_dq_errors",   reason_array(HARD_CHECKS))
            .select(*SILVER_COLUMNS, "_dq_errors"))


# ---------- 1. Prepare ----------
@dp.temporary_view(name="recent_prepared")
def recent_prepared():
    return _prepare(conform_recent(spark.readStream.table(BRONZE_RECENT)))

@dp.temporary_view(name="historical_prepared")
def historical_prepared():
    return _prepare(conform_historical(spark.readStream.table(BRONZE_HISTORICAL)))


# ---------- 2. Validate (expectations) ----------
@dp.temporary_view(name="recent_valid")
@dp.expect_all(as_expectations(SOFT_CHECKS))           # warn: count only
@dp.expect_all_or_drop(as_expectations(HARD_CHECKS))   # drop: bad rows removed
def recent_valid():
    return spark.readStream.table("recent_prepared").drop("_dq_errors")

@dp.temporary_view(name="historical_valid")
@dp.expect_all(as_expectations(SOFT_CHECKS))
@dp.expect_all_or_drop(as_expectations(HARD_CHECKS))
def historical_valid():
    return spark.readStream.table("historical_prepared").drop("_dq_errors")


# ---------- 3. Silver via AUTO CDC (dedup by flight_key) ----------
dp.create_streaming_table(
    name=SILVER,
    comment="Conformed, validated, deduplicated flights (2004-present)",
    cluster_by=["flight_date", "origin"],
)

dp.create_auto_cdc_flow(
    name="silver_from_recent",
    target=SILVER, source="recent_valid",
    keys=["flight_key"], sequence_by="_ingestion_timestamp",
    stored_as_scd_type=1,
)

dp.create_auto_cdc_flow(
    name="silver_from_historical",
    target=SILVER, source="historical_valid",
    keys=["flight_key"], sequence_by="_ingestion_timestamp",
    stored_as_scd_type=1, once=True,
)


# ---------- 4. Quarantine ----------
dp.create_streaming_table(
    name=QUARANTINE,
    comment="Rows that failed a hard check, with reason codes in _dq_errors",
    cluster_by=["flight_date"],
)

@dp.append_flow(target=QUARANTINE, name="quarantine_from_recent")
def quarantine_from_recent():
    return spark.readStream.table("recent_prepared").where(F.size("_dq_errors") > 0)

@dp.append_flow(target=QUARANTINE, name="quarantine_from_historical", once=True)
def quarantine_from_historical():
    return (_prepare(conform_historical(spark.read.table(BRONZE_HISTORICAL)))
            .where(F.size("_dq_errors") > 0))