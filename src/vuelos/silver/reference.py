from pyspark.sql import functions as F

from vuelos.common.config import table_name


def clean_airlines(airlines_raw):
    """Aerolíneas de Bronze -> Silver: nombres del contrato, sin espacios, una fila por código."""
    return (
        airlines_raw
        .select(
            F.trim(F.col("IATA_CODE")).alias("airline_code"),
            F.trim(F.col("AIRLINE")).alias("airline_name"),
        )
        .dropDuplicates(["airline_code"])
    )


def clean_airports(airports_raw):
    """Aeropuertos de Bronze -> Silver: tipa las coordenadas y deja una fila por código."""
    return (
        airports_raw
        .select(
            F.trim(F.col("IATA_CODE")).alias("airport_code"),
            F.trim(F.col("AIRPORT")).alias("airport_name"),
            F.trim(F.col("CITY")).alias("city"),
            F.trim(F.col("STATE")).alias("state"),
            F.trim(F.col("COUNTRY")).alias("country"),
            F.expr("try_cast(LATITUDE AS DOUBLE)").alias("latitude"),    # nulo si no es un número
            F.expr("try_cast(LONGITUDE AS DOUBLE)").alias("longitude"),
        )
        .dropDuplicates(["airport_code"])
    )


def build_silver_reference(spark, settings, batch_id):
    """Lee aerolíneas y aeropuertos de Bronze, los limpia y los guarda en Silver (full load)."""
    airlines = clean_airlines(spark.table(table_name(settings, "bronze", "airlines_raw")))
    airports = clean_airports(spark.table(table_name(settings, "bronze", "airports_raw")))

    summary = {"batch_id": batch_id}
    for name, df in (("airlines", airlines), ("airports", airports)):
        target = table_name(settings, "silver", name)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
        summary[name] = spark.table(target).count()

    return summary