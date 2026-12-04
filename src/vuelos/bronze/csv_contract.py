CORRUPT_COLUMN = "_corrupt_record"

EXPECTED_COLUMNS = {
    "flights": [
        "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER",
        "TAIL_NUMBER", "ORIGIN_AIRPORT", "DESTINATION_AIRPORT",
        "SCHEDULED_DEPARTURE", "DEPARTURE_TIME", "DEPARTURE_DELAY", "TAXI_OUT",
        "WHEELS_OFF", "SCHEDULED_TIME", "ELAPSED_TIME", "AIR_TIME", "DISTANCE",
        "WHEELS_ON", "TAXI_IN", "SCHEDULED_ARRIVAL", "ARRIVAL_TIME",
        "ARRIVAL_DELAY", "DIVERTED", "CANCELLED", "CANCELLATION_REASON",
        "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY",
        "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
    ],
    "airlines": ["IATA_CODE", "AIRLINE"],
    "airports": [
        "IATA_CODE", "AIRPORT", "CITY", "STATE", "COUNTRY", "LATITUDE", "LONGITUDE",
    ],
}


def check_header(actual_columns, expected_columns):
    """
    Compara el encabezado leído con el esperado.

    Devuelve un diccionario con:
      missing    -> columnas esperadas que no vinieron (rompen el contrato)
      unexpected -> columnas que vinieron de más (se conservan: Bronze guarda tal cual)
    El orden de las columnas no importa.
    """
    actual = [c.strip() for c in actual_columns]
    missing = [c for c in expected_columns if c not in actual]
    unexpected = [c for c in actual if c not in expected_columns]
    return {"missing": missing, "unexpected": unexpected}