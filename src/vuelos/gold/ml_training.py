from pyspark.sql import Window
from pyspark.sql import functions as F

from vuelos.common.config import table_name
from vuelos.gold.weather_join import join_weather
from vuelos.gold.publish import publish_table
from vuelos.gold.ml_dictionary import (
    DICTIONARY,
    column_comments,
    make_dictionary
)


WEATHER_COLUMNS = [
    "temperature_c",
    "precipitation_mm",
    "snowfall_cm",
    "wind_speed_kmh",
    "wind_gusts_kmh",
    "cloud_cover_pct"
]


def add_exclusion_reason(df):
    """Identifica qué vuelos pueden formar parte de Gold B."""

    missing_weather = F.lit(False)

    for column in WEATHER_COLUMNS:
        missing_weather = missing_weather | F.col(column).isNull()

    return df.withColumn(
        "exclusion_reason",
        F.when(F.col("is_cancelled"), "cancelled")
        .when(F.col("is_diverted"), "diverted")
        .when(
            F.col("is_cancelled").isNull() |
            F.col("is_diverted").isNull(),
            "unknown_status"
        )
        .when(F.col("sched_dep_utc").isNull(), "missing_utc")
        .when(~F.col("has_weather"), "no_weather")
        .when(missing_weather, "incomplete_weather")
        .when(F.col("arr_delay").isNull(), "missing_target")
        .otherwise("included")
    )


def add_calendar_features(df, holidays):
    holiday_days = (
        holidays.select(
            F.col("holiday_date").alias("flight_date")
        )
        .distinct()
        .withColumn("is_holiday", F.lit(True))
    )

    return (
        df.join(holiday_days, "flight_date", "left")
        .fillna(False, subset=["is_holiday"])
        .withColumn("month", F.month("flight_date"))
        .withColumn("is_weekend", F.col("day_of_week") >= 6)
    )


def day_number(column):
    return F.datediff(
        F.to_date(column),
        F.lit("1970-01-01").cast("date")
    )


def add_history_features(flights, history, history_days, threshold):
    """Calcula el comportamiento histórico sin fuga de información."""

    history = (
        history.filter(
            ~F.col("is_cancelled") &
            ~F.col("is_diverted") &
            F.col("arr_delay").isNotNull() &
            F.col("sched_arr_utc").isNotNull()
        )
        .withColumn(
            "arrival_utc",
            F.expr("timestampadd(MINUTE, arr_delay, sched_arr_utc)")
        )
        .withColumn("_day", day_number("arrival_utc"))
        .withColumn(
            "delayed",
            (F.col("arr_delay") >= threshold).cast("long")
        )
    )

    flights = flights.withColumn(
        "_day", day_number("sched_dep_utc")
    )

    for key, prefix in [
        ("airline_code", "airline"),
        ("origin_airport", "origin")
    ]:

        daily = history.groupBy(key, "_day").agg(
            F.count("*").alias("n"),
            F.sum("delayed").alias("delayed")
        )

        days = flights.select(key, "_day").distinct().select(
            key,
            "_day",
            F.lit(0).cast("long").alias("n"),
            F.lit(0).cast("long").alias("delayed")
        )

        daily = daily.unionByName(days).groupBy(key, "_day").agg(
            F.sum("n").alias("n"),
            F.sum("delayed").alias("delayed")
        )

        window = (
            Window.partitionBy(key)
            .orderBy("_day")
            .rangeBetween(-history_days - 1, -2)
        )

        count_col = f"{prefix}_flights_history"
        rate_col = f"{prefix}_delay_rate_history"

        stats = (
            daily.withColumn(
                count_col,
                F.coalesce(F.sum("n").over(window), F.lit(0))
            )
            .withColumn(
                rate_col,
                F.when(
                    F.col(count_col) > 0,
                    F.sum("delayed").over(window) / F.col(count_col)
                )
            )
            .select(key, "_day", count_col, rate_col)
        )

        flights = flights.join(stats, [key, "_day"], "left")
        flights = flights.fillna(0, subset=[count_col])

    return flights.drop("_day")


def add_split(df, train_end, validation_end):
    """Divide el dataset utilizando un criterio temporal."""

    return df.withColumn(
        "split",
        F.when(
            F.col("flight_date") <= F.lit(train_end), "train"
        )
        .when(
            F.col("flight_date") <= F.lit(validation_end), "validation"
        )
        .otherwise("test")
    )


def make_training(flights, weather, holidays, ml):
    """Construye el dataset y el registro de exclusiones."""

    threshold = ml["delay_threshold_minutes"]

    joined = join_weather(flights, weather)
    classified = add_exclusion_reason(joined)

    log = classified.groupBy("exclusion_reason").count()

    training = classified.filter(
        F.col("exclusion_reason") == "included"
    )

    training = add_calendar_features(training, holidays)

    training = add_history_features(
        training,
        flights,
        ml["history_days"],
        threshold
    )

    training = training.withColumn(
        "target",
        (F.col("arr_delay") >= threshold).cast("int")
    )

    training = add_split(
        training,
        ml["train_end"],
        ml["validation_end"]
    )

    # Seleccionamos únicamente las columnas permitidas.
    return training.select(*DICTIONARY), log


def build_ml_training(spark, settings, batch_id):
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    read = lambda name: spark.table(
        table_name(settings, "silver", name)
    )

    flights = read("flights")

    training, log = make_training(
        flights,
        read("weather_hourly"),
        read("holidays"),
        settings["ml"]
    )

    counts = {
        row.exclusion_reason: row["count"]
        for row in log.collect()
    }

    if sum(counts.values()) != flights.count():
        raise RuntimeError(
            "La unión con clima alteró la cantidad de vuelos"
        )

    if counts.get("included", 0) == 0:
        raise RuntimeError("No hay vuelos elegibles para Gold B")

    target = table_name(settings, "gold", "ml_flight_delay_training")

    rows = publish_table(
        spark,
        training,
        target,
        "Dataset de entrenamiento para predecir retrasos de llegada",
        column_comments()
    )

    result = spark.table(target)

    if rows != counts["included"]:
        raise RuntimeError("Cantidad incorrecta de vuelos en Gold B")

    if result.select("flight_id").distinct().count() != rows:
        raise RuntimeError("Existen vuelos duplicados en Gold B")

    # Registro de exclusiones
    log_target = table_name(settings, "gold", "ml_exclusions")

    log = (
        log.withColumn("_batch_id", F.lit(batch_id))
        .withColumn("logged_at", F.current_timestamp())
    )

    log.write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(log_target)

    # Diccionario de datos
    dictionary_target = table_name(settings, "gold", "ml_dictionary")

    dictionary = make_dictionary(spark, result)

    dictionary.write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(dictionary_target)

    # Distribución de clases por partición
    distribution = [
        row.asDict()
        for row in result.groupBy("split", "target").count().collect()
    ]

    return {
        "table": target,
        "rows": rows,
        "batch_id": batch_id,
        "exclusions": counts,
        "distribution": distribution
    }
