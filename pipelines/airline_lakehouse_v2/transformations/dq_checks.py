from pyspark import pipelines as dp
from pyspark.sql import functions as F

SILVER     = "airline_analytics.silver_v2.flights"
QUARANTINE = "airline_analytics.silver_v2.flights_quarantine"


@dp.materialized_view(
    name="airline_analytics.silver_v2.dq_quarantine_rate_by_file",
    comment="Quarantine rate per source file. The run fails if any file exceeds 0.5%.",
)
@dp.expect_or_fail("quarantine_rate_max_0_5_pct", "quarantine_rate <= 0.005")
def dq_quarantine_rate_by_file():
    silver = (spark.read.table(SILVER)
              .groupBy("_source_file").agg(F.count("*").alias("silver_rows")))
    quarantine = (spark.read.table(QUARANTINE)
                  .groupBy("_source_file").agg(F.count("*").alias("quarantine_rows")))
    return (silver.join(quarantine, "_source_file", "full")
            .fillna(0, ["silver_rows", "quarantine_rows"])
            .withColumn("quarantine_rate",
                        F.col("quarantine_rows") / (F.col("silver_rows") + F.col("quarantine_rows"))))