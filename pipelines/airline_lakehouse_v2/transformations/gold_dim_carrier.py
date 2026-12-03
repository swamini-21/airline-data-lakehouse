from datetime import date
from pyspark import pipelines as dp

OPEN_START = date(1900, 1, 1)
OPEN_END   = date(9999, 12, 31)

CARRIERS = [
    ("9E", "Endeavor Air", OPEN_START, OPEN_END),
    ("AA", "American Airlines", OPEN_START, OPEN_END),
    ("AQ", "Aloha Airlines", OPEN_START, OPEN_END),
    ("AS", "Alaska Airlines", OPEN_START, OPEN_END),
    ("B6", "JetBlue Airways", OPEN_START, OPEN_END),
    ("CO", "Continental Airlines", OPEN_START, OPEN_END),
    ("DH", "Independence Air", OPEN_START, OPEN_END),
    ("DL", "Delta Air Lines", OPEN_START, OPEN_END),
    ("EV", "ExpressJet Airlines", OPEN_START, OPEN_END),
    ("F9", "Frontier Airlines", OPEN_START, OPEN_END),
    ("FL", "AirTran Airways", OPEN_START, OPEN_END),
    ("G4", "Allegiant Air", OPEN_START, OPEN_END),
    ("HA", "Hawaiian Airlines", OPEN_START, OPEN_END),
    ("HP", "America West Airlines", OPEN_START, OPEN_END),
    ("MQ", "Envoy Air", OPEN_START, OPEN_END),
    ("NK", "Spirit Airlines", OPEN_START, OPEN_END),
    ("NW", "Northwest Airlines", OPEN_START, OPEN_END),
    ("OH", "Comair", OPEN_START, date(2010, 12, 31)),
    ("OH", "PSA Airlines", date(2018, 1, 1), OPEN_END),   # no OH flights 2011-2017 (verified)
    ("OO", "SkyWest Airlines", OPEN_START, OPEN_END),
    ("QX", "Horizon Air", OPEN_START, OPEN_END),
    ("TZ", "ATA Airlines", OPEN_START, OPEN_END),
    ("UA", "United Airlines", OPEN_START, OPEN_END),
    ("US", "US Airways", OPEN_START, OPEN_END),
    ("VX", "Virgin America", OPEN_START, OPEN_END),
    ("WN", "Southwest Airlines", OPEN_START, OPEN_END),
    ("XE", "ExpressJet Airlines (Continental Express)", OPEN_START, OPEN_END),
    ("YV", "Mesa Airlines", OPEN_START, OPEN_END),
    ("YX", "Republic Airways", OPEN_START, OPEN_END),
]


@dp.materialized_view(
    name="airline_analytics.gold_v2.dim_carrier",
    comment="Carrier names with effective date ranges (OH code reused by two airlines)",
)
@dp.expect_or_fail("valid_date_range", "effective_start <= effective_end")
def dim_carrier():
    return spark.createDataFrame(
        CARRIERS,
        "carrier_code STRING, carrier_name STRING, effective_start DATE, effective_end DATE",
    )