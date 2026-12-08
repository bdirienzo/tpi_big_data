
import pytest

from pyspark.sql import functions as F

from vuelos.gold.ml_training import (
    add_history_features,
    add_exclusion_reason,
    add_split,
    WEATHER_COLUMNS
)


def history_data(spark):
    df = spark.createDataFrame(
        [
            ("AA", "ATL", "2015-01-05 12:00:00", 20, False, False),
            ("AA", "ATL", "2015-01-06 12:00:00", 5, False, False),
            ("AA", "JFK", "2015-01-07 12:00:00", 30, False, False),
            ("AA", "ATL", "2015-01-09 12:00:00", 40, False, False),
            ("AA", "ATL", "2015-01-11 12:00:00", 50, False, False),
            ("AA", "ATL", "2015-01-05 12:00:00", 30, True, False),
            ("AA", "ATL", "2015-01-05 12:00:00", 30, False, True)
        ],
        """
        airline_code STRING,
        origin_airport STRING,
        sched_arr_utc STRING,
        arr_delay INT,
        is_cancelled BOOLEAN,
        is_diverted BOOLEAN
        """
    )

    return df.withColumn(
        "sched_arr_utc", F.to_timestamp("sched_arr_utc")
    )


def flight_data(spark):
    df = spark.createDataFrame(
        [
            ("a", "AA", "ATL", "2015-01-10 15:00:00"),
            ("b", "XX", "XXX", "2015-01-10 15:00:00")
        ],
        """
        flight_id STRING,
        airline_code STRING,
        origin_airport STRING,
        sched_dep_utc STRING
        """
    )

    return df.withColumn(
        "sched_dep_utc", F.to_timestamp("sched_dep_utc")
    )


def test_variables_historicas(spark):
    result = add_history_features(
        flight_data(spark), history_data(spark), 30, 15
    )

    row = result.filter(F.col("flight_id") == "a").first()

    assert row.airline_flights_history == 3
    assert row.airline_delay_rate_history == pytest.approx(2 / 3)

    assert row.origin_flights_history == 2
    assert row.origin_delay_rate_history == 0.5


def test_sin_historial(spark):
    result = add_history_features(
        flight_data(spark), history_data(spark), 30, 15
    )

    row = result.filter(F.col("flight_id") == "b").first()

    assert row.airline_flights_history == 0
    assert row.airline_delay_rate_history is None
    assert row.origin_flights_history == 0
    assert row.origin_delay_rate_history is None


def test_sin_fuga_de_informacion(spark):
    flights = flight_data(spark)
    history = history_data(spark)

    original = add_history_features(
        flights, history, 30, 15
    )

    modified = history.withColumn(
        "arr_delay",
        F.when(
            F.to_date("sched_arr_utc") >= F.lit("2015-01-09"),
            100
        ).otherwise(F.col("arr_delay"))
    )

    result = add_history_features(
        flights, modified, 30, 15
    )

    assert original.orderBy("flight_id").collect() == \
        result.orderBy("flight_id").collect()


def test_conserva_cantidad_de_vuelos(spark):
    flights = flight_data(spark)

    result = add_history_features(
        flights, history_data(spark), 30, 15
    )

    assert result.count() == flights.count()


def test_particiones_temporales(spark):
    df = spark.createDataFrame(
        [
            ("2015-08-31",),
            ("2015-09-01",),
            ("2015-10-31",),
            ("2015-11-01",)
        ],
        "flight_date STRING"
    ).withColumn("flight_date", F.to_date("flight_date"))

    result = add_split(df, "2015-08-31", "2015-10-31")

    assert [
        row.split for row in result.orderBy("flight_date").collect()
    ] == ["train", "validation", "validation", "test"]


def test_exclusiones(spark):
    df = spark.createDataFrame(
        [
            ("a", False, False, True, 20),
            ("b", True, False, True, 20),
            ("c", False, True, True, 20),
            ("d", False, False, False, 20),
            ("e", False, False, True, None)
        ],
        """
        flight_id STRING,
        is_cancelled BOOLEAN,
        is_diverted BOOLEAN,
        has_weather BOOLEAN,
        arr_delay INT
        """
    )

    df = df.withColumn(
        "sched_dep_utc",
        F.to_timestamp(F.lit("2015-01-01 12:00:00"))
    )

    for column in WEATHER_COLUMNS:
        df = df.withColumn(column, F.lit(10.0))

    result = add_exclusion_reason(df)

    reasons = {
        row.flight_id: row.exclusion_reason
        for row in result.collect()
    }

    assert reasons == {
        "a": "included",
        "b": "cancelled",
        "c": "diverted",
        "d": "no_weather",
        "e": "missing_target"
    }
