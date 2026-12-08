from pyspark.sql import functions as F

from vuelos.common.audit import add_row_hash
from vuelos.common.config import table_name
from vuelos.common.airport_codes import (
    build_airport_mapping,
    normalize_airport_codes
)


FLIGHT_KEY = [
    "flight_date", "airline_code", "flight_number",
    "origin_airport", "dest_airport", "sched_dep_ts"
]

DELAY_CAUSES = [
    "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY",
    "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY"
]


def to_int(column):
    """Convierte texto a entero."""
    return F.expr(f"try_cast({column} AS DOUBLE)").cast("int")


def hhmm_to_minutes(column):
    """Convierte un horario HHMM a minutos desde medianoche."""

    hhmm = F.lpad(F.trim(F.col(column)), 4, "0")

    return (
        F.substring(hhmm, 1, 2).cast("int") * 60
        + F.substring(hhmm, 3, 2).cast("int")
    )


def filter_flights_period(raw, period):
    """Selecciona los vuelos del período solicitado."""

    return raw.filter(
        F.expr("make_date(int(YEAR), int(MONTH), int(DAY))")
        .between(period["start_date"], period["end_date"])
    )


def clean_flights(flights_raw, mapping=None):
    """Transforma los vuelos de Bronze a Silver."""

    # Conservar los códigos originales
    flights_raw = (
        flights_raw
        .withColumn("origin_airport_raw", F.col("ORIGIN_AIRPORT"))
        .withColumn("dest_airport_raw", F.col("DESTINATION_AIRPORT"))
    )

    # Normalizar los códigos numéricos
    if mapping is not None:
        flights_raw = normalize_airport_codes(
            flights_raw,
            mapping,
            ["ORIGIN_AIRPORT", "DESTINATION_AIRPORT"]
        )

    df = (
        flights_raw
        .withColumn(
            "flight_date",
            F.expr("make_date(int(YEAR), int(MONTH), int(DAY))")
        )
        .withColumn(
            "dep_min",
            hhmm_to_minutes("SCHEDULED_DEPARTURE")
        )
        .withColumn(
            "arr_min",
            hhmm_to_minutes("SCHEDULED_ARRIVAL")
        )
        .withColumn(
            "arr_min",
            F.when(
                F.col("arr_min") < F.col("dep_min"),
                F.col("arr_min") + 1440
            ).otherwise(F.col("arr_min"))
        )
        .withColumn(
            "sched_dep_ts",
            F.expr(
                "timestampadd(MINUTE, dep_min, CAST(flight_date AS TIMESTAMP))"
            )
        )
        .withColumn(
            "sched_arr_ts",
            F.expr(
                "timestampadd(MINUTE, arr_min, CAST(flight_date AS TIMESTAMP))"
            )
        )
        .select(
            "flight_date",
            to_int("DAY_OF_WEEK").alias("day_of_week"),
            F.trim(F.col("AIRLINE")).alias("airline_code"),
            to_int("FLIGHT_NUMBER").alias("flight_number"),
            F.trim(F.col("TAIL_NUMBER")).alias("tail_number"),

            "origin_airport_raw",
            "dest_airport_raw",

            F.trim(F.col("ORIGIN_AIRPORT")).alias("origin_airport"),
            F.trim(F.col("DESTINATION_AIRPORT")).alias("dest_airport"),

            "sched_dep_ts",
            F.hour("sched_dep_ts").alias("sched_dep_hour"),
            "sched_arr_ts",

            to_int("SCHEDULED_TIME").alias("scheduled_time"),
            to_int("DISTANCE").alias("distance"),
            to_int("DEPARTURE_DELAY").alias("dep_delay"),
            to_int("ARRIVAL_DELAY").alias("arr_delay"),

            (F.trim(F.col("CANCELLED")) == "1").alias("is_cancelled"),
            (F.trim(F.col("DIVERTED")) == "1").alias("is_diverted"),

            F.expr(
                "nullif(trim(CANCELLATION_REASON), '')"
            ).alias("cancellation_reason"),

            *[to_int(c).alias(c.lower()) for c in DELAY_CAUSES],
        )
    )

    df = add_row_hash(
        df,
        FLIGHT_KEY,
        hash_column="flight_id"
    )

    columns = ["flight_id"] + [
        c for c in df.columns if c != "flight_id"
    ]

    return df.select(*columns).dropDuplicates(["flight_id"])


def build_silver_flights(spark, settings, batch_id):
    """Procesa y guarda los vuelos del período solicitado."""

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    raw = spark.table(
        table_name(settings, "bronze", "flights_raw")
    )

    # Filtrar antes de transformar
    raw = filter_flights_period(raw, settings["period"])

    codes = spark.table(
        table_name(settings, "bronze", "airport_codes_raw")
    )

    mapping = build_airport_mapping(
        codes,
        settings["airport_codes"]["start_date"],
        settings["airport_codes"]["end_date"]
    )

    target = table_name(settings, "silver", "flights")

    flights = clean_flights(raw, mapping)

    (
        flights.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    rows_in = raw.count()
    rows_out = spark.table(target).count()

    return {
        "table": target,
        "rows_in": rows_in,
        "rows_out": rows_out,
        "duplicates_dropped": rows_in - rows_out,
        "batch_id": batch_id
    }
