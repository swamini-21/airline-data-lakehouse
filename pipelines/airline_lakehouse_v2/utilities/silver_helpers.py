from pyspark.sql import functions as F, Window as W

def _clean_str(colname):
    """String columns: trim, empty string -> NULL."""
    s = F.trim(F.col(colname).cast("string"))
    return F.when(s == "", None).otherwise(s)

def num_int(colname):
    """INT (historical) or DOUBLE (recent) -> INT."""
    return F.col(colname).cast("int")
 
 
def num_dbl(colname):
    return F.col(colname).cast("double") 


def to_bool_01(colname):
    """Cancelled/Diverted: INT 0/1 in historical, DOUBLE 0.0/1.0 in recent."""
    return F.coalesce(F.col(colname).cast("int") == 1, F.lit(False))
 
 
def opt(df, colname, expr_fn, dtype="int"):
    """Use a column if the source has it, otherwise emit typed NULLs. Guards the BTS-only
    columns, which the profiling run didn't explicitly confirm."""
    return expr_fn(colname) if colname in df.columns else F.lit(None).cast(dtype)

def hhmm(colname):
    """
    Normalise an hhmm time field.
    2400 and 0 both mean midnight in this data; both are normalised to 0.
    Anything that doesn't decompose into a valid hour/minute becomes NULL.
    """
    raw = num_int(colname)
    v = F.when(raw == 2400, F.lit(0)).otherwise(raw)
    hour, minute = F.floor(v / 100), v % 100
    return F.when((v >= 0) & (v <= 2359) & (hour <= 23) & (minute <= 59), v)
 
def hhmm_to_hour(col_expr):
    return F.floor(col_expr / 100).cast("int")
 
 
def local_timestamp(date_col, hhmm_col):
    """flight_date + hhmm -> local wall-clock TIMESTAMP. See the README limitation note."""
    padded = F.lpad(hhmm_col.cast("string"), 4, "0")
    return F.to_timestamp(
        F.concat(
            date_col.cast("string"), F.lit(" "),
            F.substring(padded, 1, 2), F.lit(":"), F.substring(padded, 3, 2),
        ),
        "yyyy-MM-dd HH:mm",
    )
def clean_tail(colname):
    """Registration numbers. The historical source uses placeholder junk for unknowns."""
    t = F.upper(_clean_str(colname))
    junk = ["0", "00", "000000", "UNKNOW", "UNKNOWN", "-", "NONE"]
    return F.when(t.isin(junk) | (F.length(t) < 3), None).otherwise(t)
 
CANCELLATION_REASONS = {"A": "Carrier", "B": "Weather", "C": "National Air System", "D": "Security",
}
 
 
def cancellation_reason(code_col):
    out = F.lit(None).cast("string")
    for code, label in CANCELLATION_REASONS.items():
        out = F.when(code_col == code, F.lit(label)).otherwise(out)
    return out
 
 
def metadata_col(df, name, fallback):
    """Bronze metadata columns may not exist on both tables — degrade gracefully."""
    return F.col(name) if name in df.columns else fallback

def conform_historical(df):
    flight_date = F.make_date(num_int("Year"), num_int("Month"), num_int("DayofMonth"))
    crs_dep = hhmm("CRSDepTime")
    dep_delay = num_int("DepDelay")
    arr_delay = num_int("ArrDelay")
 
    out = (
        df.select(
            flight_date.alias("flight_date"),
            num_int("Year").alias("year"),
            num_int("Month").alias("month"),
            num_int("DayofMonth").alias("day_of_month"),
            num_int("DayOfWeek").alias("day_of_week"),
            F.upper(_clean_str("UniqueCarrier")).alias("carrier_code"),
            clean_tail("TailNum").alias("tail_number"),
            _clean_str("FlightNum").alias("flight_number"),  # already STRING in bronze
            F.upper(_clean_str("Origin")).alias("origin"),
            F.upper(_clean_str("Dest")).alias("dest"),
            crs_dep.alias("crs_dep_time_hhmm"),
            hhmm("DepTime").alias("dep_time_hhmm"),
            hhmm("CRSArrTime").alias("crs_arr_time_hhmm"),
            hhmm("ArrTime").alias("arr_time_hhmm"),
            dep_delay.alias("dep_delay_min"),
            arr_delay.alias("arr_delay_min"),
            num_int("CRSElapsedTime").alias("crs_elapsed_min"),
            num_int("ActualElapsedTime").alias("actual_elapsed_min"),
            num_int("AirTime").alias("air_time_min"),
            num_int("TaxiOut").alias("taxi_out_min"),
            num_int("TaxiIn").alias("taxi_in_min"),
            num_int("Distance").alias("distance_mi"),
            to_bool_01("Cancelled").alias("is_cancelled"),
            F.upper(_clean_str("CancellationCode")).alias("cancellation_code"),
            to_bool_01("Diverted").alias("is_diverted"),
            num_int("CarrierDelay").alias("carrier_delay_min"),
            num_int("WeatherDelay").alias("weather_delay_min"),
            num_int("NASDelay").alias("nas_delay_min"),
            num_int("SecurityDelay").alias("security_delay_min"),
            num_int("LateAircraftDelay").alias("late_aircraft_delay_min"),
            metadata_col(df, "_ingestion_timestamp", F.lit(None).cast("timestamp"))
                .alias("_ingestion_timestamp"),
            metadata_col(df, "_source_file", F.lit(None).cast("string"))
                .alias("_source_file"),
        )
        # BTS-only columns have no historical equivalent.
        .withColumn("origin_airport_id", F.lit(None).cast("int"))
        .withColumn("dest_airport_id", F.lit(None).cast("int"))
        .withColumn("wheels_off_hhmm", F.lit(None).cast("int"))
        .withColumn("wheels_on_hhmm", F.lit(None).cast("int"))
        .withColumn("div_airport_landings", F.lit(None).cast("int"))
        .withColumn("_source_system", F.lit("asa_data_expo"))
    )
    return _add_derived(out)

def conform_recent(df):
    out = (
        df.select(
            F.to_date(F.col("FlightDate").cast("string")).alias("flight_date"),
            num_int("Year").alias("year"),
            num_int("Month").alias("month"),
            num_int("DayofMonth").alias("day_of_month"),
            num_int("DayOfWeek").alias("day_of_week"),
            F.upper(_clean_str("Reporting_Airline")).alias("carrier_code"),
            clean_tail("Tail_Number").alias("tail_number"),
            num_int("Flight_Number_Reporting_Airline").cast("string").alias("flight_number"),
            F.upper(_clean_str("Origin")).alias("origin"),
            F.upper(_clean_str("Dest")).alias("dest"),
            hhmm("CRSDepTime").alias("crs_dep_time_hhmm"),
            hhmm("DepTime").alias("dep_time_hhmm"),
            hhmm("CRSArrTime").alias("crs_arr_time_hhmm"),
            hhmm("ArrTime").alias("arr_time_hhmm"),
            num_int("DepDelay").alias("dep_delay_min"),
            num_int("ArrDelay").alias("arr_delay_min"),
            num_int("CRSElapsedTime").alias("crs_elapsed_min"),
            num_int("ActualElapsedTime").alias("actual_elapsed_min"),
            num_int("AirTime").alias("air_time_min"),
            num_int("TaxiOut").alias("taxi_out_min"),
            num_int("TaxiIn").alias("taxi_in_min"),
            num_int("Distance").alias("distance_mi"),
            to_bool_01("Cancelled").alias("is_cancelled"),
            F.upper(_clean_str("CancellationCode")).alias("cancellation_code"),
            to_bool_01("Diverted").alias("is_diverted"),
            num_int("CarrierDelay").alias("carrier_delay_min"),
            num_int("WeatherDelay").alias("weather_delay_min"),
            num_int("NASDelay").alias("nas_delay_min"),
            num_int("SecurityDelay").alias("security_delay_min"),
            num_int("LateAircraftDelay").alias("late_aircraft_delay_min"),
            opt(df, "OriginAirportID", num_int).alias("origin_airport_id"),
            opt(df, "DestAirportID", num_int).alias("dest_airport_id"),
            opt(df, "WheelsOff", hhmm).alias("wheels_off_hhmm"),
            opt(df, "WheelsOn", hhmm).alias("wheels_on_hhmm"),
            opt(df, "DivAirportLandings", num_int).alias("div_airport_landings"),
            metadata_col(df, "_ingestion_timestamp", F.lit(None).cast("timestamp"))
                .alias("_ingestion_timestamp"),
            metadata_col(df, "_source_file", F.lit(None).cast("string"))
                .alias("_source_file"),
        )
        .withColumn("_source_system", F.lit("bts_transtats"))
    )
    return _add_derived(out)

def _add_derived(df):
    dep_delay, arr_delay = F.col("dep_delay_min"), F.col("arr_delay_min")
 
    return (
        df
        .withColumn("quarter", F.quarter("flight_date"))
        .withColumn("crs_dep_hour", hhmm_to_hour(F.col("crs_dep_time_hhmm")))
        .withColumn(
            "scheduled_departure_local_ts",
            local_timestamp(F.col("flight_date"), F.col("crs_dep_time_hhmm")),
        )
        # BTS convention: negative delay (early) is floored at 0 for "delay minutes".
        .withColumn("dep_delay_min_pos", F.greatest(dep_delay, F.lit(0)))
        .withColumn("arr_delay_min_pos", F.greatest(arr_delay, F.lit(0)))
        # THE harmonisation: derived from minutes on both sides, not mapped from source flags.
        .withColumn("dep_del15", F.when(dep_delay.isNotNull(), dep_delay >= 15))
        .withColumn("arr_del15", F.when(arr_delay.isNotNull(), arr_delay >= 15))
        .withColumn("cancellation_reason", cancellation_reason(F.col("cancellation_code")))
        .withColumn(
            "has_delay_cause_detail",
            F.coalesce(F.col("carrier_delay_min").isNotNull(), F.lit(False)),
        )
        .withColumn(
            "flight_key",
            F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("~"))
                                       for c in NATURAL_KEY]), 256),
        )
        .withColumn("_silver_processed_at", F.current_timestamp())
    )
NATURAL_KEY = ["flight_date", "carrier_code", "flight_number",
               "origin", "dest", "crs_dep_time_hhmm"]

SILVER_COLUMNS = [
    # identity + date
    "flight_key", "flight_date", "year", "quarter", "month", "day_of_month", "day_of_week",
    # carrier / route
    "carrier_code", "tail_number", "flight_number", "origin", "dest",
    # times (hhmm ints, local to the airport)
    "crs_dep_time_hhmm", "dep_time_hhmm", "crs_arr_time_hhmm", "arr_time_hhmm",
    "crs_dep_hour", "scheduled_departure_local_ts",
    # delay measures
    "dep_delay_min", "arr_delay_min", "dep_delay_min_pos", "arr_delay_min_pos",
    "dep_del15", "arr_del15",
    # duration / distance
    "crs_elapsed_min", "actual_elapsed_min", "air_time_min",
    "taxi_out_min", "taxi_in_min", "distance_mi",
    # status
    "is_cancelled", "cancellation_code", "cancellation_reason", "is_diverted",
    # delay attribution (populated by BTS only when arr_delay >= 15)
    "carrier_delay_min", "weather_delay_min", "nas_delay_min",
    "security_delay_min", "late_aircraft_delay_min", "has_delay_cause_detail",
    # BTS-only extras — NULL for 2004-2008
    "origin_airport_id", "dest_airport_id",
    "wheels_off_hhmm", "wheels_on_hhmm", "div_airport_landings",
    # lineage
    "_source_system", "_source_file", "_ingestion_timestamp", "_silver_processed_at", "_dq_warnings",
]

# Each check is written as its FAILURE condition, in SQL.
HARD_CHECKS = {
    "MISSING_FLIGHT_DATE":         "flight_date IS NULL",
    "MISSING_CARRIER":             "carrier_code IS NULL",
    "MISSING_ROUTE":               "origin IS NULL OR dest IS NULL",
    "ORIGIN_EQUALS_DEST":          "origin = dest",
    "MISSING_SCHEDULED_DEPARTURE": "crs_dep_time_hhmm IS NULL",
    "INVALID_DISTANCE":            "distance_mi IS NULL OR distance_mi <= 0",
}

SOFT_CHECKS = {
    "COMPLETED_WITHOUT_ARRIVAL_DATA": "NOT is_cancelled AND NOT is_diverted AND arr_delay_min IS NULL",
    "CANCELLED_BUT_ARRIVED":          "is_cancelled AND arr_time_hhmm IS NOT NULL",
    "IMPLAUSIBLE_ARR_DELAY":          "abs(arr_delay_min) > 2880",
    "NON_POSITIVE_ELAPSED":           "actual_elapsed_min <= 0",
    "AIRTIME_EXCEEDS_ELAPSED":        "air_time_min > actual_elapsed_min",
    "NEGATIVE_TAXI":                  "taxi_out_min < 0",
    "IMPLAUSIBLE_DISTANCE":           "distance_mi > 6000",
    "AIRTIME_ELAPSED_MISMATCH":       "abs(air_time_min - (actual_elapsed_min - taxi_out_min - taxi_in_min)) > 15",
}


def as_expectations(checks):
    """Turn failure conditions into pass conditions for pipeline expectations.
    A NULL result counts as a pass, the same as your v1 logic."""
    return {code: f"NOT coalesce(({cond}), false)" for code, cond in checks.items()}


def reason_array(checks):
    """Array of codes whose failure condition is true (replaces _reason_array)."""
    return F.array_compact(F.array(*[
        F.when(F.expr(cond), F.lit(code)) for code, cond in checks.items()
    ]))