from vuelos.common.config import table_name
from vuelos.gold.publish import publish_table

TABLE_COMMENT = "Airline dimension: one row per airline, plus an 'unknown' row to guarantee referential integrity."

COLUMN_COMMENTS = {
    "airline_code": "Airline IATA code (natural key). 'UNK' = unknown airline",
    "airline_name": "Airline name",
}

SCHEMA = "airline_code STRING, airline_name STRING"


def make_dim_airline(spark, airlines, unknown_code, unknown_label):
    unknown = spark.createDataFrame([(unknown_code, unknown_label)], SCHEMA)
    return airlines.select("airline_code", "airline_name").unionByName(unknown)


def build_dim_airline(spark, settings, batch_id):
    unknown = settings["gold"]["unknown"]
    airlines = spark.table(table_name(settings, "silver", "airlines"))
    target = table_name(settings, "gold", "dim_airline")

    df = make_dim_airline(spark, airlines, unknown["code"], unknown["label"])
    rows = publish_table(spark, df, target, TABLE_COMMENT, COLUMN_COMMENTS)

    return {"table": target, "rows": rows, "batch_id": batch_id}