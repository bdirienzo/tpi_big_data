import pytest

from vuelos.bronze.weather_ingestion import (
    select_top_airports, estimate_api_cost, fetch_weather, pending_airports
)
from vuelos.common.api_requests import FetchResult
from vuelos.common.config import load_settings
from vuelos.common.airport_codes import normalize_airport_codes


def test_select_top_airports(spark):
    flights = spark.createDataFrame(
        [("ATL",), ("ATL",), ("JFK",), ("10397",)], ["ORIGIN_AIRPORT"]
    )
    airports = spark.createDataFrame(
        [("ATL", "33.64", "-84.43"), ("JFK", "40.64", "-73.78")],
        ["IATA_CODE", "LATITUDE", "LONGITUDE"]
    )
    flights = normalize_airport_codes(flights, {"10397": "ATL"}, ["ORIGIN_AIRPORT"])
    result = select_top_airports(flights, airports, n=2).collect()
    counts = {row["airport_code"]: row["n_flights"] for row in result}
    assert counts == {"ATL": 3, "JFK": 1}


def test_estimate_api_cost():
    cost = estimate_api_cost(50, "2015-01-01", "2015-12-31", 6)
    assert cost == pytest.approx(782.14, abs=0.01)


def test_fetch_weather():
    settings = load_settings()
    airports = [
        {"airport_code": "ATL", "latitude": 33.64, "longitude": -84.43},
        {"airport_code": "JFK", "latitude": 40.64, "longitude": -73.78}
    ]

    def fake_fetch(get, url, params, timeout, max_retries):
        if params["latitude"] == 33.64:
            return FetchResult(200, '{"hourly": {"time": ["2015-01-01T00:00"]}}', None, 1)
        return FetchResult(503, None, "API caída", 4)

    results, errors = fetch_weather(airports, settings, fetch=fake_fetch, sleep=lambda seconds: None)
    assert len(results) == 1
    assert len(errors) == 1
    assert results[0]["airport_code"] == "ATL"


def test_pending_airports_same_batch_and_period(spark):
    period = {"start_date": "2015-01-01", "end_date": "2015-12-31"}
    airports = [{"airport_code": code} for code in ["ATL", "JFK", "LAX", "ORD"]]
    target = "test_weather_recovery"
    spark.createDataFrame([
        ("ATL", "2015-01-01", "2015-12-31", "batch1"),
        ("JFK", "2015-01-01", "2015-12-31", "old_batch"),
        ("LAX", "2015-01-01", "2015-01-31", "batch1")
    ], "airport_code STRING, start_date STRING, end_date STRING, _batch_id STRING").createOrReplaceTempView(target)

    try:
        pending = pending_airports(spark, target, airports, period, "batch1")
        assert [row["airport_code"] for row in pending] == ["JFK", "LAX", "ORD"]
        assert pending_airports(spark, target, airports, period, "new_batch") == airports
    finally:
        spark.catalog.dropTempView(target)


def test_pending_airports_first_run(spark):
    airports = [{"airport_code": "ATL"}]
    period = {"start_date": "2015-01-01", "end_date": "2015-12-31"}
    assert pending_airports(spark, "test_weather_nonexistent", airports, period, "batch1") == airports


def test_missing_coordinates():
    def unexpected_fetch(*args, **kwargs):
        pytest.fail("No debería llamar a la API sin coordenadas")

    results, errors = fetch_weather(
        [{"airport_code": "XXX", "latitude": None, "longitude": None}],
        load_settings(), fetch=unexpected_fetch, sleep=lambda seconds: None
    )
    assert results == []
    assert len(errors) == 1
    assert errors[0]["error_type"] == "MISSING_COORDINATES"
