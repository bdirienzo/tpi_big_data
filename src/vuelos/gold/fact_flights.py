from pyspark.sql import functions as F

from vuelos.common.config import table_name
from vuelos.gold.dimensions import categorize
from vuelos.gold.publish import publish_table
from vuelos.gold.weather_join import join_weather


TABLE_COMMENT = (
    "Flights fact table: one row per scheduled flight, "
    "including cancelled and diverted flights."
)

DELAY_CAUSES = [
    "air_system_delay", "security_delay", "airline_delay",
    "late_aircraft_delay", "weather_delay"
]

#descripcion de cada columna de fact_flights 
COLUMN_COMMENTS = {
    "flight_id": "Unique flight identifier (SHA-256)",
    "date_key": "Scheduled flight date, FK to dim_date",
    "airline_code": "FK to dim_airline",
    "origin_airport_code": "Origin airport, FK to dim_airport",
    "dest_airport_code": "Destination airport, FK to dim_airport",
    "weather_key": "FK to dim_weather. -1 = no weather data",
    "flight_number": "Flight number",
    "tail_number": "Aircraft tail number",
    "sched_dep_ts": "Scheduled departure in local time",
    "sched_dep_utc": "Scheduled departure in UTC",
    "sched_dep_hour": "Scheduled departure hour in local time",
    "cancellation_reason": "Reason for cancellation",
    "scheduled_time": "Scheduled flight duration in minutes",
    "distance": "Distance between airports in miles",
    "dep_delay": "Departure delay in minutes",
    "arr_delay": "Arrival delay in minutes",
    "air_system_delay": "Minutes of delay caused by the air system",
    "security_delay": "Minutes of delay caused by security",
    "airline_delay": "Minutes of delay caused by the airline",
    "late_aircraft_delay": "Minutes of delay caused by a late aircraft",
    "weather_delay": "Minutes of delay caused by weather",
    "is_dep_delayed": "Departure delay greater than or equal to threshold",
    "is_arr_delayed": "Arrival delay greater than or equal to threshold",
    "is_cancelled": "1 if cancelled, 0 otherwise",
    "is_diverted": "1 if diverted, 0 otherwise"
}


#A cada vuelo le busca su weather_key
def add_weather_key(flights, weather, dim_weather, precipitation, wind, unknown_key):
    df = join_weather(flights, weather)
    df = (
        df.withColumn("precipitation_category", categorize(
            "precipitation_mm", precipitation["bins"], precipitation["labels"]
        ))
        .withColumn("wind_category", categorize(
            "wind_speed_kmh", wind["bins"], wind["labels"]
        ))
    )
    keys = dim_weather.select("precipitation_category", "wind_category", "weather_key")
    return (
        df.join(keys, ["precipitation_category", "wind_category"], "left")
        .fillna(unknown_key, subset=["weather_key"])
    )

#Si el codigo de vuelo no existe en la dim, lo reemplaza por UNK
def map_to_dimension(df, column, codes, unknown_code):
    known = (
        codes.select(F.col(codes.columns[0]).alias(column))
        .distinct().withColumn("_known", F.lit(True))
    )
    return (
        df.join(known, column, "left")
        .withColumn(column, F.when(F.col("_known"), F.col(column)).otherwise(F.lit(unknown_code)))
        .drop("_known")
    )


#Arma la tabla de hechos: una fila por vuelo con sus claves y medidas 
def make_fact_flights(flights, weather, dim_airline, dim_airport, dim_weather, gold, threshold):
    unknown = gold["unknown"]
    categories = gold["weather_categories"]

    df = add_weather_key(
        flights, weather, dim_weather,
        categories["precipitation_mm"], categories["wind_speed_kmh"],
        unknown["weather_key"]
    )
    df = (
        df.withColumnRenamed("origin_airport", "origin_airport_code")
        .withColumnRenamed("dest_airport", "dest_airport_code")
    )
    df = map_to_dimension(df, "airline_code", dim_airline.select("airline_code"), unknown["code"])
    for column in ("origin_airport_code", "dest_airport_code"):
        df = map_to_dimension(df, column, dim_airport.select("airport_code"), unknown["code"])

    return df.select(
        "flight_id",
        F.date_format("flight_date", "yyyyMMdd").cast("int").alias("date_key"),
        "airline_code", "origin_airport_code", "dest_airport_code", "weather_key",
        "flight_number", "tail_number", "sched_dep_ts", "sched_dep_utc",
        "sched_dep_hour", "cancellation_reason", "scheduled_time", "distance",
        "dep_delay", "arr_delay", *DELAY_CAUSES,
        F.when(~F.col("is_cancelled"),
               (F.col("dep_delay") >= threshold).cast("int")).alias("is_dep_delayed"),
        F.when(~F.col("is_cancelled") & ~F.col("is_diverted"),
               (F.col("arr_delay") >= threshold).cast("int")).alias("is_arr_delayed"),
        F.col("is_cancelled").cast("int").alias("is_cancelled"),
        F.col("is_diverted").cast("int").alias("is_diverted")
    )


#Cuenta claves de la fact que no existen en su dimension
def orphan_counts(fact, dim_date, dim_airline, dim_airport, dim_weather):
    dimensions = {
        "date_key": dim_date.select("date_key"),
        "airline_code": dim_airline.select("airline_code"),
        "origin_airport_code": dim_airport.select(F.col("airport_code").alias("origin_airport_code")),
        "dest_airport_code": dim_airport.select(F.col("airport_code").alias("dest_airport_code")),
        "weather_key": dim_weather.select("weather_key")
    }
    return {key: fact.join(dim, key, "left_anti").count() for key, dim in dimensions.items()}


#Validamos: (principal, la llama el notebook g3a): arma las 4 dimensiones y las publica
def validate_fact(fact, expected_rows, unknown):
    """Controla el grano de la tabla y obtiene sus métricas en una agregación."""
    stats = fact.agg(
        F.count("*").alias("rows"),
        F.countDistinct("flight_id").alias("unique_ids"),
        F.count(F.when(F.col("weather_key") == unknown["weather_key"], 1)).alias("without_weather"),
        F.count(F.when(F.col("origin_airport_code") == unknown["code"], 1)).alias("unknown_origin"),
        F.count(F.when(F.col("dest_airport_code") == unknown["code"], 1)).alias("unknown_dest")
    ).first().asDict()

    if stats["rows"] != expected_rows:
        raise RuntimeError("Gold A no conserva la cantidad de vuelos de Silver")
    if stats["unique_ids"] != stats["rows"]:
        raise RuntimeError("Gold A contiene flight_id nulos o duplicados")

    stats.pop("unique_ids")
    return stats


#( la principal, la llama el notebook g3b): arma, publica y valida fact_flights
def build_fact_flights(spark, settings, batch_id):
def build_fact_flights(spark, settings, batch_id):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    gold = settings["gold"]
    silver = lambda name: spark.table(table_name(settings, "silver", name))
    dims = {
        name: spark.table(table_name(settings, "gold", name))
        for name in ("dim_date", "dim_airline", "dim_airport", "dim_weather")
    }
    target = table_name(settings, "gold", "fact_flights")
    flights = silver("flights")
    df = make_fact_flights(
        flights, silver("weather_hourly"), dims["dim_airline"], dims["dim_airport"],
        dims["dim_weather"], gold, settings["ml"]["delay_threshold_minutes"]
    )
    publish_table(spark, df, target, TABLE_COMMENT, COLUMN_COMMENTS)
    fact = spark.table(target)
    stats = validate_fact(fact, flights.count(), gold["unknown"])
    orphans = orphan_counts(
        fact, dims["dim_date"], dims["dim_airline"], dims["dim_airport"], dims["dim_weather"]
    )
    if any(orphans.values()):
        raise RuntimeError(f"Falló la integridad referencial: {orphans}")
    return {"table": target, "batch_id": batch_id, **stats}
