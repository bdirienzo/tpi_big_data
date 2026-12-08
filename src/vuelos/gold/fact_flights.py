from pyspark.sql import functions as F

from vuelos.common.config import table_name
from vuelos.gold.dim_weather import categorize
from vuelos.gold.publish import publish_table

TABLE_COMMENT = ("Flights fact table: one row per scheduled flight, including cancelled and diverted flights. "
                 "Every row joins with dim_date, dim_airline, dim_airport (origin and destination) and dim_weather.")

DELAY_CAUSES = ["air_system_delay", "security_delay", "airline_delay", "late_aircraft_delay", "weather_delay"]

COLUMN_COMMENTS = {
    "flight_id": "Flight identifier (SHA-256 of date, airline, flight number, origin, destination and scheduled time)",
    "date_key": "Scheduled flight date, FK to dim_date",
    "airline_code": "FK to dim_airline. 'UNK' if the airline is not in the dimension",
    "origin_airport_code": "Origin airport, FK to dim_airport. 'UNK' if not in the dimension (October numeric codes)",
    "dest_airport_code": "Destination airport, FK to dim_airport. 'UNK' if not in the dimension (October numeric codes)",
    "weather_key": "Weather at the origin in the scheduled departure hour, FK to dim_weather. -1 = no weather data",
    "flight_number": "Flight number (degenerate dimension)",
    "tail_number": "Aircraft tail number (degenerate dimension)",
    "sched_dep_hour": "Scheduled departure hour, local time of the origin (0-23)",
    "cancellation_reason": "A = airline, B = weather, C = national air system, D = security; null if not cancelled",
    "scheduled_time": "Scheduled flight duration in minutes",
    "distance": "Distance between airports in miles",
    "dep_delay": "Departure delay in minutes (negative = early); null if cancelled",
    "arr_delay": "Arrival delay in minutes (negative = early); null if cancelled or diverted",
    "air_system_delay": "Minutes of delay caused by the national air system",
    "security_delay": "Minutes of delay caused by security",
    "airline_delay": "Minutes of delay caused by the airline",
    "late_aircraft_delay": "Minutes of delay caused by a late incoming aircraft",
    "weather_delay": "Minutes of delay caused by weather",
    "is_dep_delayed": "1 if dep_delay >= delay threshold (settings, 15 min), 0 if not, null if cancelled",
    "is_arr_delayed": "1 if arr_delay >= delay threshold (settings, 15 min), 0 if not, null if cancelled or diverted",
    "is_cancelled": "1 if the flight was cancelled, 0 if not",
    "is_diverted": "1 if the flight was diverted, 0 if not",
}


def add_weather_key(flights, weather, dim_weather, precipitation, wind, unknown_key):
    hourly = weather.select(
        F.col("airport_code").alias("origin_airport"),
        F.col("weather_date").alias("dep_date"),
        F.col("weather_hour").alias("sched_dep_hour"),
        categorize("precipitation_mm", precipitation["bins"], precipitation["labels"]).alias("precipitation_category"),
        categorize("wind_speed_kmh", wind["bins"], wind["labels"]).alias("wind_category"),
    )
    keys = dim_weather.select("precipitation_category", "wind_category", "weather_key")
    return (
        flights
        .withColumn("dep_date", F.to_date("sched_dep_ts"))
        .join(hourly, ["origin_airport", "dep_date", "sched_dep_hour"], "left")
        .join(keys, ["precipitation_category", "wind_category"], "left")
        .withColumn("weather_key", F.coalesce(F.col("weather_key"), F.lit(unknown_key)))
    )


def map_to_dimension(df, column, codes, unknown_code):
    known = codes.select(F.col(codes.columns[0]).alias(column)).distinct().withColumn("_known", F.lit(True))
    return (
        df.join(known, column, "left")
        .withColumn(column, F.when(F.col("_known"), F.col(column)).otherwise(F.lit(unknown_code)))
        .drop("_known")
    )


def make_fact_flights(flights, weather, dim_airline, dim_airport, dim_weather, gold, threshold):
    unknown = gold["unknown"]
    categories = gold["weather_categories"]
    airports = dim_airport.select("airport_code")

    df = add_weather_key(flights, weather, dim_weather, categories["precipitation_mm"],
                         categories["wind_speed_kmh"], unknown["weather_key"])
    df = df.withColumnRenamed("origin_airport", "origin_airport_code").withColumnRenamed("dest_airport", "dest_airport_code")
    df = map_to_dimension(df, "airline_code", dim_airline.select("airline_code"), unknown["code"])
    df = map_to_dimension(df, "origin_airport_code", airports, unknown["code"])
    df = map_to_dimension(df, "dest_airport_code", airports, unknown["code"])

    return df.select(
        "flight_id",
        F.date_format("flight_date", "yyyyMMdd").cast("int").alias("date_key"),
        "airline_code", "origin_airport_code", "dest_airport_code", "weather_key",
        "flight_number", "tail_number", "sched_dep_hour", "cancellation_reason",
        "scheduled_time", "distance", "dep_delay", "arr_delay", *DELAY_CAUSES,
        (F.col("dep_delay") >= threshold).cast("int").alias("is_dep_delayed"),
        (F.col("arr_delay") >= threshold).cast("int").alias("is_arr_delayed"),
        F.col("is_cancelled").cast("int").alias("is_cancelled"),
        F.col("is_diverted").cast("int").alias("is_diverted"),
    )


def orphan_counts(fact, dim_date, dim_airline, dim_airport, dim_weather):
    airports = dim_airport.select("airport_code")
    return {
        "date_key": fact.join(dim_date.select("date_key"), "date_key", "left_anti").count(),
        "airline_code": fact.join(dim_airline.select("airline_code"), "airline_code", "left_anti").count(),
        "origin_airport_code": fact.join(airports.withColumnRenamed("airport_code", "origin_airport_code"),
                                         "origin_airport_code", "left_anti").count(),
        "dest_airport_code": fact.join(airports.withColumnRenamed("airport_code", "dest_airport_code"),
                                       "dest_airport_code", "left_anti").count(),
        "weather_key": fact.join(dim_weather.select("weather_key"), "weather_key", "left_anti").count(),
    }


def build_fact_flights(spark, settings, batch_id):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    gold = settings["gold"]
    silver = lambda name: spark.table(table_name(settings, "silver", name))
    dims = {name: spark.table(table_name(settings, "gold", name))
            for name in ("dim_date", "dim_airline", "dim_airport", "dim_weather")}
    target = table_name(settings, "gold", "fact_flights")

    df = make_fact_flights(silver("flights"), silver("weather_hourly"), dims["dim_airline"], dims["dim_airport"],
                           dims["dim_weather"], gold, settings["ml"]["delay_threshold_minutes"])
    rows = publish_table(spark, df, target, TABLE_COMMENT, COLUMN_COMMENTS)

    fact = spark.table(target)
    orphans = orphan_counts(fact, dims["dim_date"], dims["dim_airline"], dims["dim_airport"], dims["dim_weather"])
    if any(orphans.values()):
        raise RuntimeError(f"Referential integrity failed (rows without match per key): {orphans}")

    unknown = gold["unknown"]
    return {
        "table": target, "rows": rows, "batch_id": batch_id,
        "without_weather": fact.filter(F.col("weather_key") == unknown["weather_key"]).count(),
        "unknown_origin": fact.filter(F.col("origin_airport_code") == unknown["code"]).count(),
        "unknown_dest": fact.filter(F.col("dest_airport_code") == unknown["code"]).count(),
    }