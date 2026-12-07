from pyspark.sql import Window
from pyspark.sql import functions as F

from vuelos.common.config import table_name

# Nombre de cada variable de la API -> nombre en Silver (con su unidad)
RENAMES = {
    "temperature_2m": "temperature_c",
    "precipitation": "precipitation_mm",
    "snowfall": "snowfall_cm",
    "wind_speed_10m": "wind_speed_kmh",
    "wind_gusts_10m": "wind_gusts_kmh",
    "cloud_cover": "cloud_cover_pct",
}


def json_schema(variables):
    """Esquema del JSON de Open-Meteo: solo las partes que usamos."""
    arrays = ", ".join(f"{v}: ARRAY<DOUBLE>" for v in variables)
    return f"STRUCT<utc_offset_seconds: INT, timezone: STRING, hourly: STRUCT<time: ARRAY<STRING>, {arrays}>>"


def explode_weather(weather_raw, variables):
    """Una fila por aeropuerto con el JSON -> una fila por aeropuerto y hora."""
    parsed = weather_raw.select("airport_code", F.from_json("response_json", json_schema(variables)).alias("j"))
    arrays = parsed.select(
        "airport_code",
        F.col("j.utc_offset_seconds").alias("utc_offset_seconds"),
        F.col("j.timezone").alias("timezone"),
        F.col("j.hourly.time").alias("time"),
        *[F.col(f"j.hourly.{v}").alias(v) for v in variables],
    )
    # arrays_zip junta la posición i de cada arreglo; explode la convierte en una fila
    rows = arrays.select(
        "airport_code", "utc_offset_seconds", "timezone",
        F.explode(F.arrays_zip("time", *variables)).alias("h"),
    )
    return rows.select(
        "airport_code", "utc_offset_seconds", "timezone",
        F.col("h.time").alias("time"),
        *[F.col(f"h.{v}").alias(RENAMES.get(v, v)) for v in variables],
    )


def to_local_time(df):
    """
    La API devuelve la hora con un desfase fijo todo el año (sin horario de verano).
    Los vuelos están en hora local real (con horario de verano). Para unirlos:
    hora con desfase fijo -> UTC -> hora local real de la zona del aeropuerto.
    """
    utc = F.expr("timestampadd(SECOND, -utc_offset_seconds, to_timestamp(time, \"yyyy-MM-dd'T'HH:mm\"))")
    return (
        df.withColumn("weather_utc", utc)
        .withColumn("weather_ts", F.from_utc_timestamp("weather_utc", F.col("timezone")))
        .withColumn("weather_date", F.to_date("weather_ts"))
        .withColumn("weather_hour", F.hour("weather_ts"))
    )


def clean_weather(weather_raw, variables):
    """Bronze -> Silver: explota el JSON, corrige la hora y deja una fila por aeropuerto, fecha y hora."""
    df = to_local_time(explode_weather(weather_raw, variables))
    # Cuando se atrasa el reloj, la 1 AM aparece dos veces: nos quedamos con la primera (orden UTC)
    first = Window.partitionBy("airport_code", "weather_date", "weather_hour").orderBy("weather_utc")
    df = df.withColumn("n", F.row_number().over(first)).filter(F.col("n") == 1)
    measures = [RENAMES.get(v, v) for v in variables]
    return df.select("airport_code", "weather_ts", "weather_date", "weather_hour", *measures)


def build_silver_weather(spark, settings, batch_id):
    """Lee el clima de Bronze, lo explota a una fila por hora y lo guarda en Silver (full load)."""
    # Los timestamps se guardan como "hora de reloj": trabajamos en UTC para que no se corran
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    raw = spark.table(table_name(settings, "bronze", "weather_raw"))
    target = table_name(settings, "silver", "weather_hourly")

    clean_weather(raw, settings["weather"]["hourly_variables"]) \
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)

    result = spark.table(target)
    return {"table": target, "airports": result.select("airport_code").distinct().count(),
            "rows": result.count(), "batch_id": batch_id}