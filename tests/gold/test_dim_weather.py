import pytest

from vuelos.gold.dim_weather import categorize, make_dim_weather

PRECIPITATION_BINS = [0.0, 1.0, 4.0]
PRECIPITATION_LABELS = ["No rain", "Light", "Moderate", "Heavy"]
WIND_BINS = [20.0, 40.0]
WIND_LABELS = ["Calm", "Moderate", "Strong"]


def categories(spark, values, bins, labels):
    df = spark.createDataFrame([(v,) for v in values], "value DOUBLE")
    return [r.category for r in df.select(categorize("value", bins, labels).alias("category")).collect()]


def test_precipitation_cuts_are_inclusive(spark):
    values = [0.0, 0.1, 1.0, 1.1, 4.0, 4.1]
    expected = ["No rain", "Light", "Light", "Moderate", "Moderate", "Heavy"]
    assert categories(spark, values, PRECIPITATION_BINS, PRECIPITATION_LABELS) == expected


def test_wind_cuts_are_inclusive(spark):
    values = [19.9, 20.0, 20.1, 40.0, 40.1]
    expected = ["Calm", "Calm", "Moderate", "Moderate", "Strong"]
    assert categories(spark, values, WIND_BINS, WIND_LABELS) == expected


def test_missing_value_has_no_category(spark):
    assert categories(spark, [None], WIND_BINS, WIND_LABELS) == [None]


def test_labels_must_match_bins():
    with pytest.raises(ValueError):
        categorize("value", WIND_BINS, ["Calm", "Strong"])


def test_dim_weather_has_every_combination_plus_unknown(spark):
    df = make_dim_weather(spark, PRECIPITATION_LABELS, WIND_LABELS, -1, "Unknown")
    assert df.count() == 13
    assert df.select("weather_key").distinct().count() == 13
    unknown = df.filter("weather_key = -1").first()
    assert unknown.precipitation_category == "Unknown"
    assert unknown.wind_category == "Unknown"