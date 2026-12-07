from pyspark.sql import functions as F

from vuelos.common.config import table_name

# Esquema de cada feriado en el JSON de Nager.Date (solo los campos que usamos)
HOLIDAY_SCHEMA = "ARRAY<STRUCT<date: STRING, name: STRING, countryCode: STRING, global: BOOLEAN>>"


def clean_holidays(holidays_raw):
    """Bronze -> Silver: una fila por fecha de feriado federal (nacional)."""
    rows = holidays_raw.select(F.explode(F.from_json("response_json", HOLIDAY_SCHEMA)).alias("h"))
    return (
        rows
        .filter(F.col("h.global"))  # global = true -> feriado de todo el país (los regionales quedan afuera)
        .groupBy(F.to_date("h.date").alias("holiday_date"), F.col("h.countryCode").alias("country_code"))
        # si dos feriados caen el mismo día, se juntan los nombres para no duplicar fechas
        .agg(F.concat_ws(" / ", F.sort_array(F.collect_set("h.name"))).alias("holiday_name"))
        .select("holiday_date", "holiday_name", "country_code")
    )


def build_silver_holidays(spark, settings, batch_id):
    """Lee los feriados de Bronze, los explota y los guarda en Silver (full load)."""
    raw = spark.table(table_name(settings, "bronze", "holidays_raw"))
    target = table_name(settings, "silver", "holidays")

    clean_holidays(raw).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)

    return {"table": target, "holidays": spark.table(target).count(), "batch_id": batch_id}