from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE_RECENT = "airline_analytics.bronze_v2.flights_recent"
DIM_AIRPORT   = "airline_analytics.gold_v2.dim_airport"

# 17 airports that appear only in pre-2009 data (no BTS metadata available)
PRE_2009_AIRPORTS = [
    ("VIS", "Visalia", "CA", "California"),
    ("ILE", "Killeen", "TX", "Texas"),
    ("HKY", "Hickory", "NC", "North Carolina"),
    ("ISO", "Kinston", "NC", "North Carolina"),
    ("DUT", "Unalaska", "AK", "Alaska"),
    ("APF", "Naples", "FL", "Florida"),
    ("LNY", "Lanai City", "HI", "Hawaii"),
    ("MKK", "Kaunakakai", "HI", "Hawaii"),
    ("SOP", "Pinehurst/Southern Pines", "NC", "North Carolina"),
    ("MTH", "Marathon", "FL", "Florida"),
    ("SLE", "Salem", "OR", "Oregon"),
    ("GLH", "Greenville", "MS", "Mississippi"),
    ("PMD", "Palmdale", "CA", "California"),
    ("MKC", "Kansas City", "MO", "Missouri"),
    ("CBM", "Columbus", "MS", "Mississippi"),
    ("RCA", "Rapid City", "SD", "South Dakota"),
    ("SKA", "Spokane", "WA", "Washington"),
]


def _airport_side(df, prefix):
    """Select one side (Origin or Dest) of the flight as an airport row."""
    code_col = "Origin" if prefix == "Origin" else "Dest"
    return df.select(
        F.col(code_col).alias("airport_code"),
        F.col(f"{prefix}AirportID").cast("int").alias("airport_id"),
        F.initcap(F.col(f"{prefix}CityName")).alias("city_name"),
        F.col(f"{prefix}State").alias("state_code"),
        F.col(f"{prefix}StateName").alias("state_name"),
    )


@dp.materialized_view(
    name=DIM_AIRPORT,
    comment="Airports from BTS 2009+ metadata, plus 17 manually added pre-2009-only airports",
)
@dp.expect_or_fail("airport_code_not_null", "airport_code IS NOT NULL")
def dim_airport():
    bronze = spark.read.table(BRONZE_RECENT)
    main = (_airport_side(bronze, "Origin")
            .union(_airport_side(bronze, "Dest"))
            .distinct()
            .withColumn("data_coverage", F.lit("bts_2009_onward")))
    patch = (spark.createDataFrame(
                PRE_2009_AIRPORTS,
                "airport_code STRING, city_name STRING, state_code STRING, state_name STRING")
             .withColumn("airport_id", F.lit(None).cast("int"))
             .withColumn("data_coverage", F.lit("pre_2009_only")))
    return main.unionByName(patch)


@dp.materialized_view(
    name="airline_analytics.gold_v2.dq_dim_airport_duplicates",
    comment="Airport codes that appear more than once in dim_airport. Must be empty.",
)
@dp.expect_or_fail("airport_code_unique", "row_count = 1")
def dq_dim_airport_duplicates():
    return (spark.read.table(DIM_AIRPORT)
            .groupBy("airport_code").agg(F.count("*").alias("row_count"))
            .where("row_count > 1"))
    