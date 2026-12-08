from pyspark.sql import functions as F

from vuelos.common.config import table_name
from vuelos.gold.publish import publish_table

TABLE_COMMENT = ("Airport dimension: one row per airport, plus an 'unknown' row (October numeric codes). "
                 "Used twice in fact_flights: as origin and as destination.")

COLUMN_COMMENTS = {
    "airport_code": "Airport IATA code (natural key). 'UNK' = unknown airport",
    "airport_name": "Airport name",
    "city": "City",
    "state": "US state",
    "country": "Country",
    "latitude": "Latitude in degrees; null if missing in the source",
    "longitude": "Longitude in degrees; null if missing in the source",
    "has_weather": "True if the airport has hourly weather (top origin airports by number of flights)",
}

SCHEMA = ("airport_code STRING, airport_name STRING, city STRING, state STRING, country STRING, "
          "latitude DOUBLE, longitude DOUBLE, has_weather BOOLEAN")


def make_dim_airport(spark, airports, weather, unknown_code, unknown_label):
    with_weather = weather.select("airport_code").distinct().withColumn("has_weather", F.lit(True))
    dim = (
        airports
        .join(with_weather, "airport_code", "left")
        .withColumn("has_weather", F.coalesce(F.col("has_weather"), F.lit(False)))
        .select("airport_code", "airport_name", "city", "state", "country", "latitude", "longitude", "has_weather")
    )
    unknown = spark.createDataFrame([(unknown_code, unknown_label, None, None, None, None, None, False)], SCHEMA)
    return dim.unionByName(unknown)


def build_dim_airport(spark, settings, batch_id):
    unknown = settings["gold"]["unknown"]
    airports = spark.table(table_name(settings, "silver", "airports"))
    weather = spark.table(table_name(settings, "silver", "weather_hourly"))
    target = table_name(settings, "gold", "dim_airport")

    df = make_dim_airport(spark, airports, weather, unknown["code"], unknown["label"])
    rows = publish_table(spark, df, target, TABLE_COMMENT, COLUMN_COMMENTS)

    return {"table": target, "rows": rows, "with_weather": df.filter("has_weather").count(), "batch_id": batch_id}