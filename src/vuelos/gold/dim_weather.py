from pyspark.sql import functions as F

from vuelos.common.config import table_name
from vuelos.gold.publish import publish_table

TABLE_COMMENT = ("Weather dimension: one row per combination of precipitation and wind category at departure, "
                 "plus an 'unknown' row (key -1) for flights without weather data.")

COLUMN_COMMENTS = {
    "weather_key": "Surrogate key of the weather combination. -1 = no weather data",
    "precipitation_category": "Precipitation in the hour before departure (mm), bucketed with the cuts in settings.yaml",
    "precipitation_rank": "Sort order of the precipitation category (0 = unknown)",
    "wind_category": "Wind speed at departure (km/h), bucketed with the cuts in settings.yaml",
    "wind_rank": "Sort order of the wind category (0 = unknown)",
}

SCHEMA = "weather_key INT, precipitation_category STRING, precipitation_rank INT, wind_category STRING, wind_rank INT"


def categorize(column, bins, labels):
    if len(labels) != len(bins) + 1:
        raise ValueError(f"Expected {len(bins) + 1} labels for {len(bins)} bins, got {len(labels)}")
    value = F.col(column)
    category = F.when(value <= bins[0], labels[0])
    for limit, label in zip(bins[1:], labels[1:]):
        category = category.when(value <= limit, label)
    return F.when(value.isNotNull(), category.otherwise(labels[-1]))


def make_dim_weather(spark, precipitation_labels, wind_labels, unknown_key, unknown_label):
    rows = [
        (p * len(wind_labels) + w + 1, p_label, p + 1, w_label, w + 1)
        for p, p_label in enumerate(precipitation_labels)
        for w, w_label in enumerate(wind_labels)
    ]
    rows.append((unknown_key, unknown_label, 0, unknown_label, 0))
    return spark.createDataFrame(rows, SCHEMA)


def build_dim_weather(spark, settings, batch_id):
    gold = settings["gold"]
    categories = gold["weather_categories"]
    target = table_name(settings, "gold", "dim_weather")

    df = make_dim_weather(spark, categories["precipitation_mm"]["labels"], categories["wind_speed_kmh"]["labels"],
                          gold["unknown"]["weather_key"], gold["unknown"]["label"])
    rows = publish_table(spark, df, target, TABLE_COMMENT, COLUMN_COMMENTS)

    return {"table": target, "rows": rows, "batch_id": batch_id}