from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp, lit, expr

LANDING = "/Volumes/airline_analytics/bronze/landing/"

@dp.table(
    name="airline_analytics.bronze_v2.flights_recent",
    comment="BTS on-time CSVs, loaded incrementally with Auto Loader"
)
def flights_recent():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")          # keep numeric types
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("pathGlobFilter", "*.csv")
        .load(LANDING)
        .withColumn("_source_system", lit("bts_transtats_reporting_carrier"))
        .withColumn("_ingestion_timestamp", current_timestamp())
        .withColumn("_source_file", col("_metadata.file_path")).withColumn("_rescued_data", expr("""
            CASE WHEN size(map_filter(
                     from_json(_rescued_data, 'map<string,string>'),
                     (k, v) -> k <> '_file_path' AND NOT (k = '_c109' AND v = '')
                 )) > 0
                 THEN _rescued_data
            END"""))
    )