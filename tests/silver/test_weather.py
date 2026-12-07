import json
from datetime import date, datetime, timedelta

from vuelos.silver.weather import clean_weather

VARIABLES = ["temperature_2m", "precipitation"]


def weather_raw(spark):
    """Un año de clima de Atlanta con desfase fijo (-5 h), como lo devuelve Open-Meteo.
    El valor de cada hora es su posición en el arreglo, para saber qué hora quedó en cada fila."""
    start, hours = datetime(2015, 1, 1), 8760
    times = [(start + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(hours)]
    body = {"utc_offset_seconds": -18000, "timezone": "America/New_York",
            "hourly": {"time": times, **{v: [float(i) for i in range(hours)] for v in VARIABLES}}}
    return spark.createDataFrame([("ATL", json.dumps(body))], "airport_code STRING, response_json STRING")


def value_at(df, day, hour):
    rows = df.filter((df.weather_date == day) & (df.weather_hour == hour)).collect()
    return [r.temperature_c for r in rows]


def test_una_fila_por_hora_y_nombres_de_silver(spark):
    df = clean_weather(weather_raw(spark), VARIABLES)
    assert set(df.columns) == {"airport_code", "weather_ts", "weather_date", "weather_hour",
                               "temperature_c", "precipitation_mm"}
    assert df.count() == 8759  # 8760 horas menos la 1 AM repetida de noviembre


def test_invierno_no_cambia_la_hora(spark):
    df = clean_weather(weather_raw(spark), VARIABLES)
    assert value_at(df, date(2015, 1, 1), 14) == [14.0]


def test_verano_corrige_una_hora(spark):
    # 1/7 00:00 hora real (con horario de verano) = 30/6 23:00 con desfase fijo = posición 4343
    df = clean_weather(weather_raw(spark), VARIABLES)
    assert value_at(df, date(2015, 7, 1), 0) == [4343.0]


def test_cambio_de_horario_de_marzo_no_tiene_las_2am(spark):
    df = clean_weather(weather_raw(spark), VARIABLES)
    assert value_at(df, date(2015, 3, 8), 2) == []


def test_cambio_de_horario_de_noviembre_deja_una_sola_1am(spark):
    df = clean_weather(weather_raw(spark), VARIABLES)
    assert len(value_at(df, date(2015, 11, 1), 1)) == 1