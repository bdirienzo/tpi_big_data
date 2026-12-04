from vuelos.common.config import (
    load_settings,
    apply_overrides,
    table_name,
    landing_path
)


def test_load_settings():
    settings = load_settings()

    assert "catalog" in settings
    assert "period" in settings
    assert "weather" in settings


def test_apply_overrides():
    settings = load_settings()

    result = apply_overrides(settings, {
        "catalog": "vuelos_test",
        "start_date": "2015-02-01"
    })

    assert result["catalog"] == "vuelos_test"
    assert result["period"]["start_date"] == "2015-02-01"
    assert settings["catalog"] != "vuelos_test"


def test_table_name():
    settings = load_settings()

    result = table_name(settings, "bronze", "flights_raw")

    assert result == f"{settings['catalog']}.bronze.flights_raw"


def test_landing_path():
    settings = load_settings()

    result = landing_path(settings, "flights")

    assert result.endswith("/landing/flights.csv")