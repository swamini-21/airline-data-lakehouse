from pyspark import pipelines as dp
from pyspark.sql import functions as F

FCT = "airline_analytics.gold_v2.fct_flights"


def _performance_measures():
    """Shared measures for both aggregate tables (same as v1)."""
    not_cancelled = ~F.col("is_cancelled")
    return [
        F.count("*").alias("flight_count"),
        F.sum(F.when(~F.col("is_cancelled") & ~F.col("is_diverted"), 1).otherwise(0)).alias("completed_count"),
        F.sum(F.col("is_cancelled").cast("int")).alias("cancelled_count"),
        F.sum(F.col("is_diverted").cast("int")).alias("diverted_count"),
        F.avg(F.when(not_cancelled, F.col("dep_delay_min"))).alias("avg_dep_delay_min"),
        F.avg(F.when(not_cancelled, F.col("arr_delay_min"))).alias("avg_arr_delay_min"),
        F.sum(F.col("dep_del15").cast("int")).alias("dep_del15_count"),
        F.sum(F.col("arr_del15").cast("int")).alias("arr_del15_count"),
        F.avg("taxi_out_min").alias("avg_taxi_out_min"),
        F.avg("taxi_in_min").alias("avg_taxi_in_min"),
        F.sum("distance_mi").alias("total_distance_mi"),
        F.coalesce(F.sum("carrier_delay_min"), F.lit(0)).alias("carrier_delay_min"),
        F.coalesce(F.sum("weather_delay_min"), F.lit(0)).alias("weather_delay_min"),
        F.coalesce(F.sum("nas_delay_min"), F.lit(0)).alias("nas_delay_min"),
        F.coalesce(F.sum("security_delay_min"), F.lit(0)).alias("security_delay_min"),
        F.coalesce(F.sum("late_aircraft_delay_min"), F.lit(0)).alias("late_aircraft_delay_min"),
    ]


@dp.materialized_view(
    name="airline_analytics.gold_v2.agg_daily_carrier_route_performance",
    comment="Daily performance per carrier and route, for dashboards",
    cluster_by=["flight_date", "carrier_code"],
)
def agg_daily_carrier_route_performance():
    return (spark.read.table(FCT)
            .groupBy("flight_date", "carrier_code", "origin", "dest", "route")
            .agg(*_performance_measures()))


@dp.materialized_view(
    name="airline_analytics.gold_v2.agg_monthly_carrier_performance",
    comment="Monthly performance per carrier",
)
def agg_monthly_carrier_performance():
    return (spark.read.table(FCT)
            .groupBy("year", "month", "carrier_code")
            .agg(*_performance_measures()))