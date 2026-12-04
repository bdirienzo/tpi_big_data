from vuelos.bronze.holidays_ingestion import fetch_holidays
from vuelos.common.api_requests import FetchResult
from vuelos.common.config import load_settings


def test_fetch_holidays():
    settings = load_settings()

    def fake_fetch(*args):
        return FetchResult(
            200,
            '[{"date": "2015-01-01", "name": "New Year"}]',
            None,
            1
        )

    results, errors = fetch_holidays(
        settings, fetch=fake_fetch
    )

    assert len(results) == 1
    assert len(errors) == 0
    assert results[0]["year"] == 2015
    assert results[0]["country_code"] == "US"


def test_fetch_holidays_error():
    settings = load_settings()

    def fake_fetch(*args):
        return FetchResult(
            503, None, "API caída", 4
        )

    results, errors = fetch_holidays(
        settings, fetch=fake_fetch
    )

    assert len(results) == 0
    assert len(errors) == 1