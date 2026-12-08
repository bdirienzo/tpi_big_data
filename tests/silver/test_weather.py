import json
from datetime import date, datetime, timedelta

from pyspark.sql import functions as F

from vuelos.silver.weather import clean_weather, filter_weather_period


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


def test_una_fila_por_hora_utc(spark):
    df = clean_weather(weather_raw(spark), VARIABLES)

    assert df.count() == 8760
    assert df.select("airport_code", "weather_utc").distinct().count() == 8760

    assert set(df.columns) == {
        "airport_code",
        "weather_api_time",
        "weather_utc",
        "weather_ts",
        "weather_date",
        "weather_hour",
        "timezone",
        "utc_offset_seconds",
        "temperature_c",
        "precipitation_mm"
    }


def test_conversion_utc(spark):
    df = clean_weather(weather_raw(spark), VARIABLES)

    row = (
        df.filter(F.col("weather_api_time") == "2015-01-01T00:00")
        .withColumn("utc", F.date_format("weather_utc", "yyyy-MM-dd HH:mm"))
        .first()
    )

    assert row.utc == "2015-01-01 05:00"


def test_invierno_no_cambia_la_hora(spark):
    df = clean_weather(weather_raw(spark), VARIABLES)

    assert value_at(df, date(2015, 1, 1), 14) == [14.0]


def test_verano_corrige_una_hora(spark):
    df = clean_weather(weather_raw(spark), VARIABLES)

    assert value_at(df, date(2015, 7, 1), 0) == [4343.0]


def test_cambio_horario_marzo(spark):
    df = clean_weather(weather_raw(spark), VARIABLES)

    assert value_at(df, date(2015, 3, 8), 2) == []


def test_cambio_horario_noviembre(spark):
    df = clean_weather(weather_raw(spark), VARIABLES)

    assert len(value_at(df, date(2015, 11, 1), 1)) == 2


def test_elimina_duplicados(spark):
    raw = weather_raw(spark)

    df = clean_weather(raw.union(raw), VARIABLES)

    assert df.count() == 8760


def test_filter_weather_period(spark):
    raw = (
        weather_raw(spark)
        .withColumn("start_date", F.lit("2015-01-01"))
        .withColumn("end_date", F.lit("2015-12-31"))
    )

    period = {
        "start_date": "2015-01-01",
        "end_date": "2015-12-31"
    }

    assert filter_weather_period(raw, VARIABLES, period).count() == 8760

    period["end_date"] = "2015-01-31"

    assert filter_weather_period(raw, VARIABLES, period).count() == 0
