from pyspark.sql import functions as F
from timezonefinder import TimezoneFinder

from vuelos.common.config import table_name


def clean_airlines(airlines_raw): #limpia las aerolineas
    return (
        airlines_raw.select(
            F.trim("IATA_CODE").alias("airline_code"),
            F.trim("AIRLINE").alias("airline_name")
        )
        .dropDuplicates(["airline_code"])
    )


def clean_airports(airports_raw, timezone_overrides=None): 
    #limpia los aeropuertos y les calcula la zona horaria
    timezone_overrides = timezone_overrides or {}

    airports = (
        airports_raw.select(
            F.trim("IATA_CODE").alias("airport_code"),
            F.trim("AIRPORT").alias("airport_name"),
            F.trim("CITY").alias("city"),
            F.trim("STATE").alias("state"),
            F.trim("COUNTRY").alias("country"),
            F.expr("try_cast(LATITUDE AS DOUBLE)").alias("latitude"),
            F.expr("try_cast(LONGITUDE AS DOUBLE)").alias("longitude")
        )
        .dropDuplicates(["airport_code"])
    )

    finder = TimezoneFinder() #creamos el buscador de zonas horarias, llamamos a TimezoneFinder: libreria externa 
    rows = []

    for row in airports.collect():
        timezone = None

        if row.latitude is not None and row.longitude is not None: 
            #si tiene coordenadas --> calculamos su zona horaria
            timezone = finder.timezone_at(
                lat=row.latitude,
                lng=row.longitude
            )

        # Zona horaria de respaldo si faltan coordenadas
        # Si no tiene: las busca en timezone_overrides de settings.yaml
        if timezone is None:
            timezone = timezone_overrides.get(row.airport_code)

        rows.append((row.airport_code, timezone))

    timezones = airports.sparkSession.createDataFrame(
        rows, "airport_code STRING, timezone STRING"
    )

    return airports.join(timezones, "airport_code", "left")


def build_silver_reference(spark, settings, batch_id):
    airlines = clean_airlines(
        spark.table(table_name(settings, "bronze", "airlines_raw"))
    )

    airports = clean_airports(
        spark.table(table_name(settings, "bronze", "airports_raw")),
        settings.get("timezone_overrides", {})
    )

    summary = {"batch_id": batch_id}

    for name, df in (("airlines", airlines), ("airports", airports)):
        target = table_name(settings, "silver", name)

        df.write.format("delta").mode("overwrite") \
            .option("overwriteSchema", "true").saveAsTable(target)

        summary[name] = spark.table(target).count()

    return summary
