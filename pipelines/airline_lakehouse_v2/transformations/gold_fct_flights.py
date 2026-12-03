from pyspark import pipelines as dp
from pyspark.sql import functions as F

SILVER = "airline_analytics.silver_v2.flights"
DEP_HOUR = F.floor(F.col("crs_dep_time_hhmm") / 100)


@dp.materialized_view(
    name="airline_analytics.gold_v2.fct_flights",
    comment="Gold fact: one row per flight, from silver_v2.flights",
    cluster_by=["flight_date", "carrier_code"],
)
def fct_flights():
    return (
        spark.read.table(SILVER)
        .withColumn("has_dq_warning", F.size("_dq_warnings") > 0)
        .withColumn("air_time_unreliable",
                    F.array_contains("_dq_warnings", "AIRTIME_ELAPSED_MISMATCH"))
        .withColumnRenamed("_source_system", "data_source")
        .drop("_ingestion_timestamp", "_silver_processed_at", "_dq_warnings", "_source_file",
              "cancellation_code", "crs_dep_hour", "dep_delay_min_pos", "arr_delay_min_pos")
        .withColumn("route", F.concat_ws("-", F.col("origin"), F.col("dest")))
        .withColumn("departure_time_block",
            F.when(DEP_HOUR.between(0, 5),   "Early Morning")
             .when(DEP_HOUR.between(6, 11),  "Morning")
             .when(DEP_HOUR.between(12, 16), "Afternoon")
             .when(DEP_HOUR.between(17, 20), "Evening")
             .when(DEP_HOUR.between(21, 23), "Night"))
        .withColumn("haul_length",
            F.when(F.col("distance_mi") < 500,  "Short-haul")
             .when(F.col("distance_mi") < 1500, "Medium-haul")
             .otherwise("Long-haul"))
    )