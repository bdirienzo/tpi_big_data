import pytest
from datetime import date

from vuelos.gold.dimensions import (
    make_dim_date,
    make_dim_airline,
    make_dim_airport,
    make_dim_weather,
    categorize
)


PRECIPITATION_BINS = [0.0, 1.0, 4.0]
PRECIPITATION_LABELS = ["No rain", "Light", "Moderate", "Heavy"]

WIND_BINS = [20.0, 40.0]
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


def test_one_row_per_day_of_the_year(spark):
    df = dim_date(spark)

    assert df.count() == 365
    assert df.select("date_key").distinct().count() == 365


def test_holiday_is_flagged(spark):
    row = dim_date(spark).filter("date_key = 20150704").first()

    assert row.is_holiday is True
    assert row.holiday_name == "Independence Day"
    assert row.day_of_week == 6
    assert row.is_weekend is True


def test_regular_day_is_not_a_holiday(spark):
    row = dim_date(spark).filter("date_key = 20150105").first()

    assert row.is_holiday is False
    assert row.holiday_name is None
    assert row.day_of_week == 1
    assert row.is_weekend is False


# DIMENSION AEROLINEA

def test_dim_airline_adds_unknown_row(spark):
    airlines = spark.createDataFrame(
        [("AA", "American Airlines")],
        "airline_code STRING, airline_name STRING"
    )

    rows = {
        r.airline_code: r.airline_name
        for r in make_dim_airline(
            spark, airlines, "UNK", "Unknown"
        ).collect()
    }

    assert rows == {
        "AA": "American Airlines",
        "UNK": "Unknown"
    }


# DIMENSION AEROPUERTO

def test_dim_airport_flags_airports_with_weather(spark):
    airports = spark.createDataFrame(
        [
            ("ATL", "Atlanta Intl", "Atlanta",
             "GA", "USA", 33.6, -84.4),

            ("ABQ", "Albuquerque Intl", "Albuquerque",
             "NM", "USA", 35.0, -106.6)
        ],
        """
        airport_code STRING,
        airport_name STRING,
        city STRING,
        state STRING,
        country STRING,
        latitude DOUBLE,
        longitude DOUBLE
        """
    )

    weather = spark.createDataFrame(
        [("ATL", 1), ("ATL", 2)],
        "airport_code STRING, weather_hour INT"
    )

    rows = {
        r.airport_code: r
        for r in make_dim_airport(
            spark, airports, weather, "UNK", "Unknown"
        ).collect()
    }

    assert len(rows) == 3
    assert rows["ATL"].has_weather is True
    assert rows["ABQ"].has_weather is False
    assert rows["UNK"].airport_name == "Unknown"
    assert rows["UNK"].has_weather is False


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
    values = [0.0, 0.1, 1.0, 1.1, 4.0, 4.1]

    expected = [
        "No rain", "Light", "Light",
        "Moderate", "Moderate", "Heavy"
    ]

    assert categories(
        spark, values,
        PRECIPITATION_BINS, PRECIPITATION_LABELS
    ) == expected


def test_wind_cuts_are_inclusive(spark):
    values = [19.9, 20.0, 20.1, 40.0, 40.1]

    expected = [
        "Calm", "Calm", "Moderate",
        "Moderate", "Strong"
    ]

    assert categories(
        spark, values, WIND_BINS, WIND_LABELS
    ) == expected


def test_missing_value_has_no_category(spark):
    assert categories(
        spark, [None], WIND_BINS, WIND_LABELS
    ) == [None]


def test_labels_must_match_bins():
    with pytest.raises(ValueError):
        categorize("value", WIND_BINS, ["Calm", "Strong"])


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
