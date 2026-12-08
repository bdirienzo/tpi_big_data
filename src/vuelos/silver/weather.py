from pyspark.sql import Window
from pyspark.sql import functions as F

from vuelos.common.config import table_name


RENAMES = {
    "temperature_2m": "temperature_c",
    "precipitation": "precipitation_mm",
    "snowfall": "snowfall_cm",
    "wind_speed_10m": "wind_speed_kmh",
    "wind_gusts_10m": "wind_gusts_kmh",
    "cloud_cover": "cloud_cover_pct",
}


def json_schema(variables):
    """Esquema del JSON de Open-Meteo."""
    arrays = ", ".join(f"{v}: ARRAY<DOUBLE>" for v in variables)
    return f"STRUCT<utc_offset_seconds: INT, timezone: STRING, hourly: STRUCT<time: ARRAY<STRING>, {arrays}>>"


def explode_weather(weather_raw, variables):
    """Convierte el JSON en una fila por aeropuerto y hora."""

    parsed = weather_raw.select(
        "airport_code",
        F.from_json("response_json", json_schema(variables)).alias("j")
    )

    arrays = parsed.select(
        "airport_code",
        F.col("j.utc_offset_seconds").alias("utc_offset_seconds"),
        F.col("j.timezone").alias("timezone"),
        F.col("j.hourly.time").alias("time"),
        *[F.col(f"j.hourly.{v}").alias(v) for v in variables],
    )

    rows = arrays.select(
        "airport_code",
        "utc_offset_seconds",
        "timezone",
        F.explode(F.arrays_zip("time", *variables)).alias("h"),
    )

    return rows.select(
        "airport_code",
        "utc_offset_seconds",
        "timezone",
        F.col("h.time").alias("time"),
        *[F.col(f"h.{v}").alias(RENAMES.get(v, v)) for v in variables],
    )


def to_local_time(df):
    """Convierte la hora de la API a la hora local del aeropuerto."""

    utc = F.expr(
        """timestampadd(SECOND, -utc_offset_seconds,
        to_timestamp(time, "yyyy-MM-dd'T'HH:mm"))"""
    )

    return (
        df.withColumn("weather_utc", utc)
        .withColumn(
            "weather_ts",
            F.from_utc_timestamp("weather_utc", F.col("timezone"))
        )
        .withColumn("weather_date", F.to_date("weather_ts"))
        .withColumn("weather_hour", F.hour("weather_ts"))
    )


def clean_weather(weather_raw, variables):
    """Transforma el clima de Bronze y elimina horas duplicadas."""

    df = to_local_time(explode_weather(weather_raw, variables))

    # Conservamos la primera hora cuando se atrasa el reloj
    first = Window.partitionBy(
        "airport_code", "weather_date", "weather_hour"
    ).orderBy("weather_utc")

    df = (
        df.withColumn("n", F.row_number().over(first))
        .filter(F.col("n") == 1)
    )

    measures = [RENAMES.get(v, v) for v in variables]

    return df.select(
        "airport_code",
        "weather_ts",
        "weather_date",
        "weather_hour",
        *measures
    )


def filter_weather_period(raw, variables, period):
    """Selecciona y transforma el clima del período solicitado."""

    raw = raw.filter(
        (F.col("start_date") == period["start_date"]) &
        (F.col("end_date") == period["end_date"])
    )

    weather = clean_weather(raw, variables)

    return weather.filter(
        F.col("weather_date").between(
            period["start_date"],
            period["end_date"]
        )
    )


def build_silver_weather(spark, settings, batch_id):
    """Procesa y guarda el clima del período solicitado en Silver."""

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    raw = spark.table(
        table_name(settings, "bronze", "weather_raw")
    )

    target = table_name(settings, "silver", "weather_hourly")

    weather = filter_weather_period(
        raw,
        settings["weather"]["hourly_variables"],
        settings["period"]
    )

    (
        weather.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    result = spark.table(target)

    return {
        "table": target,
        "airports": result.select("airport_code").distinct().count(),
        "rows": result.count(),
        "batch_id": batch_id
    }
