from vuelos.common.config import load_settings, apply_overrides


def test_apply_overrides():
    """
    Los parámetros del Job (catálogo y fechas) pisan los valores de settings.yaml sin
    modificar el diccionario original.
    """
    settings = load_settings()

    result = apply_overrides(settings, {
        "catalog": "vuelos_test",
        "start_date": "2015-02-01"
    })

    assert result["catalog"] == "vuelos_test"
    assert result["period"]["start_date"] == "2015-02-01"
    assert settings["catalog"] != "vuelos_test"
