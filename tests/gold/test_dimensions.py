from datetime import date

from vuelos.gold.dimensions import make_dim_date, make_dim_weather, categorize


PRECIPITATION_BINS = [0.0, 1.0, 4.0]
PRECIPITATION_LABELS = ["No rain", "Light", "Moderate", "Heavy"]

WIND_LABELS = ["Calm", "Moderate", "Strong"]


# DIMENSION FECHA

def dim_date(spark):
    holidays = spark.createDataFrame(
        [(date(2015, 7, 4), "Independence Day", "US")],
        "holiday_date DATE, holiday_name STRING, country_code STRING"
    )

    return make_dim_date(
        spark, "2015-01-01", "2015-12-31", holidays
    )


def test_holiday_is_flagged(spark):
    row = dim_date(spark).filter("date_key = 20150704").first()

    assert row.is_holiday is True
    assert row.holiday_name == "Independence Day"
    assert row.day_of_week == 6
    assert row.is_weekend is True


# DIMENSION CLIMA

def categories(spark, values, bins, labels):
    df = spark.createDataFrame(
        [(v,) for v in values], "value DOUBLE"
    )

    return [
        r.category
        for r in df.select(
            categorize("value", bins, labels).alias("category")
        ).collect()
    ]


def test_precipitation_cuts_are_inclusive(spark):
    """
    Los cortes de precipitación incluyen el límite: 1.0 mm es Light y 4.1 mm es Heavy.
    """
    values = [0.0, 0.1, 1.0, 1.1, 4.0, 4.1]

    expected = [
        "No rain", "Light", "Light",
        "Moderate", "Moderate", "Heavy"
    ]

    assert categories(
        spark, values,
        PRECIPITATION_BINS, PRECIPITATION_LABELS
    ) == expected


def test_dim_weather_has_every_combination_plus_unknown(spark):
    df = make_dim_weather(
        spark,
        PRECIPITATION_LABELS,
        WIND_LABELS,
        -1,
        "Unknown"
    )

    assert df.count() == 13
    assert df.select("weather_key").distinct().count() == 13

    unknown = df.filter("weather_key = -1").first()

    assert unknown.precipitation_category == "Unknown"
    assert unknown.wind_category == "Unknown"