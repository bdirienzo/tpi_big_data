import json
from datetime import date, datetime, timedelta

from pyspark.sql import functions as F

from vuelos.silver.weather import clean_weather


VARIABLES = ["temperature_2m", "precipitation"]


def weather_raw(spark):
    start = datetime(2015, 1, 1)
    hours = 8760

    times = [
        (start + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M")
        for i in range(hours)
    ]

    body = {
        "utc_offset_seconds": -18000,
        "timezone": "America/New_York",
        "hourly": {
            "time": times,
            **{v: [float(i) for i in range(hours)] for v in VARIABLES}
        }
    }

    return spark.createDataFrame(
        [("ATL", json.dumps(body))],
        "airport_code STRING, response_json STRING"
    )


def value_at(df, day, hour):
    rows = df.filter(
        (df.weather_date == day) &
        (df.weather_hour == hour)
    ).collect()

    return [r.temperature_c for r in rows]


def test_conversion_utc(spark):
    """
    La hora del clima se pasa a UTC restando el desfase de Open-Meteo (00:00 en Nueva York
    = 05:00 UTC).
    """
    df = clean_weather(weather_raw(spark), VARIABLES)

    row = (
        df.filter(F.col("weather_api_time") == "2015-01-01T00:00")
        .withColumn("utc", F.date_format("weather_utc", "yyyy-MM-dd HH:mm"))
        .first()
    )

    assert row.utc == "2015-01-01 05:00"


def test_verano_corrige_una_hora(spark):
    """
    En verano se corrige una hora: las 00:00 locales corresponden al dato que la API
    rotula 23:00 del día anterior, porque Open-Meteo usa un desfase fijo todo el año.
    """
    df = clean_weather(weather_raw(spark), VARIABLES)

    assert value_at(df, date(2015, 7, 1), 0) == [4343.0]


def test_cambio_horario_noviembre(spark):
    """
    Al atrasar el reloj en noviembre, la 1 AM local aparece dos veces y se conservan ambas
    (son horas UTC distintas).
    """
    df = clean_weather(weather_raw(spark), VARIABLES)

    assert len(value_at(df, date(2015, 11, 1), 1)) == 2
