from pyspark.sql import functions as F

from vuelos.common.audit import add_row_hash
from vuelos.common.config import table_name
from vuelos.common.airport_codes import load_airport_mapping, normalize_airport_codes


FLIGHT_KEY = [
    "flight_date", "airline_code", "flight_number",
    "origin_airport", "dest_airport", "sched_dep_ts"
]

DELAY_CAUSES = [
    "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY",
    "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY"
]


def to_int(column): #transformamos de texto a int 
    return F.expr(f"try_cast({column} AS DOUBLE)").cast("int")


def hhmm_to_minutes(column): #conierte una hora en formato hhmm a minutos desde la medianoche
    hhmm = to_int(column)
    return (hhmm / 100).cast("int") * 60 + hhmm % 100


def filter_flights_period(raw, period): 
    #armamos la fecha y nos quedamos solo con los vuelos dentro del periodo de settings.yaml (2015)
    return raw.filter(
        F.expr("make_date(int(YEAR), int(MONTH), int(DAY))")
        .between(period["start_date"], period["end_date"])
    )


def clean_flights(flights_raw, airports, mapping=None):
    flights_raw = ( #guardamos copia de codigos originales, por trazabilidad
        flights_raw
        .withColumn("origin_airport_raw", F.col("ORIGIN_AIRPORT"))
        .withColumn("dest_airport_raw", F.col("DESTINATION_AIRPORT"))
    )

    if mapping is not None:
        flights_raw = normalize_airport_codes( #llamamos normalize_airport_codes de common/airport_codes
            flights_raw, mapping, ["ORIGIN_AIRPORT", "DESTINATION_AIRPORT"]
        )

    df = (
        flights_raw
        .withColumn("flight_date", F.expr("make_date(int(YEAR), int(MONTH), int(DAY))"))
        .withColumn("dep_min", hhmm_to_minutes("SCHEDULED_DEPARTURE"))
        .withColumn("sched_dep_ts",
                    F.expr("timestampadd(MINUTE, dep_min, CAST(flight_date AS TIMESTAMP))"))
        .select(
            "flight_date",
            to_int("DAY_OF_WEEK").alias("day_of_week"),
            F.trim("AIRLINE").alias("airline_code"),
            to_int("FLIGHT_NUMBER").alias("flight_number"),
            F.trim("TAIL_NUMBER").alias("tail_number"),
            "origin_airport_raw", "dest_airport_raw",
            F.trim("ORIGIN_AIRPORT").alias("origin_airport"),
            F.trim("DESTINATION_AIRPORT").alias("dest_airport"),
            to_int("SCHEDULED_DEPARTURE").alias("sched_dep_hhmm"),
            to_int("SCHEDULED_ARRIVAL").alias("sched_arr_hhmm"),
            "sched_dep_ts",
            F.hour("sched_dep_ts").alias("sched_dep_hour"),
            to_int("SCHEDULED_TIME").alias("scheduled_time"),
            to_int("DISTANCE").alias("distance"),
            to_int("DEPARTURE_DELAY").alias("dep_delay"),
            to_int("ARRIVAL_DELAY").alias("arr_delay"),
            (F.trim("CANCELLED") == "1").alias("is_cancelled"),
            (F.trim("DIVERTED") == "1").alias("is_diverted"),
            F.expr("nullif(trim(CANCELLATION_REASON), '')").alias("cancellation_reason"),
            *[to_int(c).alias(c.lower()) for c in DELAY_CAUSES]
        )
    )

    # Obtener la zona horaria del aeropuerto de origen
    timezones = airports.select(
        F.col("airport_code").alias("origin_airport"),
        F.col("timezone").alias("origin_timezone")
    )
    df = df.join(F.broadcast(timezones), "origin_airport", "left")

    # Convertir la salida a UTC y calcular la llegada programada
    df = (
        df.withColumn("sched_dep_utc", F.to_utc_timestamp("sched_dep_ts", F.col("origin_timezone")))
        .withColumn("sched_arr_utc", F.expr("timestampadd(MINUTE, scheduled_time, sched_dep_utc)"))
    )

    df = add_row_hash(df, FLIGHT_KEY, hash_column="flight_id")
    columns = ["flight_id"] + [c for c in df.columns if c != "flight_id"] #armamos el flight_id con add_row_hash (common/audit)
    return df.select(*columns).dropDuplicates(["flight_id"])


def build_silver_flights(spark, settings, batch_id):
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    raw = spark.table(table_name(settings, "bronze", "flights_raw"))
    raw = filter_flights_period(raw, settings["period"])
    mapping = load_airport_mapping(spark, settings) 
    #carga la tabla de equivalencias de octubre de common/airport_codes
    airports = spark.table(table_name(settings, "silver", "airports"))

    target = table_name(settings, "silver", "flights")
    flights = clean_flights(raw, airports, mapping)
    flights.write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(target)

    rows_in = raw.count()
    rows_out = spark.table(target).count()
    return {
        "table": target,
        "rows_in": rows_in,
        "rows_out": rows_out,
        "duplicates_dropped": rows_in - rows_out,
        "batch_id": batch_id
    }
