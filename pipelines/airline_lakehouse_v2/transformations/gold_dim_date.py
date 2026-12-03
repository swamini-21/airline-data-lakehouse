from pyspark import pipelines as dp

START_DATE = "2004-01-01"
END_DATE   = "2030-12-31"   # extended past 2026 so new months always have a date row


@dp.materialized_view(
    name="airline_analytics.gold_v2.dim_date",
    comment="Calendar dimension 2004-2030 with US federal holidays",
)
@dp.expect_or_fail("date_key_not_null", "date_key IS NOT NULL")
def dim_date():
    import holidays
    import pandas as pd

    dates = pd.date_range(start=START_DATE, end=END_DATE, freq="D")
    us_holidays = holidays.US(years=range(dates.min().year, dates.max().year + 1))

    rows = [{
        "date_key": d.date(),
        "year": d.year,
        "quarter": (d.month - 1) // 3 + 1,
        "month": d.month,
        "month_name": d.strftime("%B"),
        "day_of_month": d.day,
        "day_of_week": d.isoweekday(),          # 1=Monday .. 7=Sunday
        "day_name": d.strftime("%A"),
        "is_weekend": d.isoweekday() in (6, 7),
        "is_us_federal_holiday": d.date() in us_holidays,
        "holiday_name": us_holidays.get(d.date()),
    } for d in dates]

    schema = ("date_key DATE, year INT, quarter INT, month INT, month_name STRING, "
              "day_of_month INT, day_of_week INT, day_name STRING, is_weekend BOOLEAN, "
              "is_us_federal_holiday BOOLEAN, holiday_name STRING")
    return spark.createDataFrame(pd.DataFrame(rows), schema)