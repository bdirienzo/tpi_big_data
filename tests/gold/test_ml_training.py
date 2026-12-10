import pytest
from pyspark.sql import functions as F

from vuelos.gold.ml_dictionary import DICTIONARY, make_dictionary
from vuelos.gold.ml_training import (
    add_history_features, add_exclusion_reason, add_split,
    make_training, WEATHER_COLUMNS
)


def history_data(spark):
    df = spark.createDataFrame([
        ("AA", "ATL", "2015-01-05 12:00:00", 20, False, False),
        ("AA", "ATL", "2015-01-06 12:00:00", 5, False, False),
        ("AA", "JFK", "2015-01-07 12:00:00", 30, False, False),
        ("AA", "ATL", "2015-01-09 12:00:00", 40, False, False),
        ("AA", "ATL", "2015-01-11 12:00:00", 50, False, False),
        ("AA", "ATL", "2015-01-05 12:00:00", 30, True, False),
        ("AA", "ATL", "2015-01-05 12:00:00", 30, False, True)
    ], """airline_code STRING, origin_airport STRING, sched_arr_utc STRING,
           arr_delay INT, is_cancelled BOOLEAN, is_diverted BOOLEAN""")
    return df.withColumn("sched_arr_utc", F.to_timestamp("sched_arr_utc"))


def flight_data(spark):
    df = spark.createDataFrame([
        ("a", "AA", "ATL", "2015-01-10 15:00:00"),
        ("b", "XX", "XXX", "2015-01-10 15:00:00")
    ], "flight_id STRING, airline_code STRING, origin_airport STRING, sched_dep_utc STRING")
    return df.withColumn("sched_dep_utc", F.to_timestamp("sched_dep_utc"))


def test_variables_historicas(spark):
    """
    Calcula la cantidad de vuelos y la tasa de demora previas por aerolínea y por origen,
    sin contar cancelados ni desviados.
    """
    row = add_history_features(flight_data(spark), history_data(spark), 30, 15).filter("flight_id = 'a'").first()
    assert row.airline_flights_history == 3
    assert row.airline_delay_rate_history == pytest.approx(2 / 3)
    assert row.origin_flights_history == 2
    assert row.origin_delay_rate_history == 0.5


def test_sin_fuga_de_informacion(spark):
    """
    Cambiar los vuelos desde el día anterior en adelante no modifica el historial: no se
    usa información del futuro.
    """
    flights, history = flight_data(spark), history_data(spark)
    original = add_history_features(flights, history, 30, 15)
    modified = history.withColumn("arr_delay", F.when(
        F.to_date("sched_arr_utc") >= F.lit("2015-01-09"), 100
    ).otherwise(F.col("arr_delay")))
    result = add_history_features(flights, modified, 30, 15)
    assert original.orderBy("flight_id").collect() == result.orderBy("flight_id").collect()


def test_ventana_historica_por_llegada_efectiva(spark):
    """
    La ventana toma 30 días que terminan 2 días antes, y ubica cada vuelo por su llegada
    real (un vuelo muy demorado queda afuera).
    """
    # Para el 10/1, la ventana de 30 días es del 10/12 al 8/1 inclusive.
    history = spark.createDataFrame([
        ("AA", "ATL", "2014-12-09 12:00:00", 0, False, False),
        ("AA", "ATL", "2014-12-10 12:00:00", 15, False, False),
        ("AA", "ATL", "2015-01-08 12:00:00", 0, False, False),
        ("AA", "ATL", "2015-01-08 23:50:00", 20, False, False),
        ("AA", "ATL", "2015-01-08 12:00:00", 3600, False, False)
    ], """airline_code STRING, origin_airport STRING, sched_arr_utc STRING,
           arr_delay INT, is_cancelled BOOLEAN, is_diverted BOOLEAN""")
    history = history.withColumn("sched_arr_utc", F.to_timestamp("sched_arr_utc"))
    row = add_history_features(flight_data(spark), history, 30, 15).filter("flight_id = 'a'").first()
    assert row.airline_flights_history == 2
    assert row.origin_flights_history == 2
    assert row.airline_delay_rate_history == 0.5
    assert row.origin_delay_rate_history == 0.5


def test_particiones_temporales(spark):
    """
    Divide en train, validation y test según la fecha UTC de salida, con los cortes del
    31/08 y el 31/10.
    """
    df = spark.createDataFrame([
        ("2015-08-31", "2015-08-31 23:59:59"),
        ("2015-08-31", "2015-09-01 00:00:00"),
        ("2015-10-31", "2015-10-31 23:59:59"),
        ("2015-10-31", "2015-11-01 00:00:00")
    ], "flight_date STRING, sched_dep_utc STRING")
    df = df.withColumn("sched_dep_utc", F.to_timestamp("sched_dep_utc"))
    result = add_split(df, "2015-08-31", "2015-10-31")
    assert [r.split for r in result.orderBy("sched_dep_utc").collect()] == [
        "train", "validation", "validation", "test"
    ]


def test_exclusiones(spark):
    """
    Asigna el motivo de exclusión: cancelado, desviado, sin clima o sin variable objetivo.
    """
    df = spark.createDataFrame([
        ("a", False, False, True, 20), ("b", True, False, True, 20),
        ("c", False, True, True, 20), ("d", False, False, False, 20),
        ("e", False, False, True, None)
    ], "flight_id STRING, is_cancelled BOOLEAN, is_diverted BOOLEAN, has_weather BOOLEAN, arr_delay INT")
    df = df.withColumn("sched_dep_utc", F.to_timestamp(F.lit("2015-01-01 12:00:00")))
    for column in WEATHER_COLUMNS:
        df = df.withColumn(column, F.lit(10.0))
    reasons = {r.flight_id: r.exclusion_reason for r in add_exclusion_reason(df).collect()}
    assert reasons == {"a": "included", "b": "cancelled", "c": "diverted", "d": "no_weather", "e": "missing_target"}


def test_dataset_completo(spark):
    """
    Arma Gold B de punta a punta: solo vuelos completados con clima, target con umbral 15,
    sin columnas que revelen el resultado y con el registro de exclusiones.
    """
    flights = spark.createDataFrame([
        ("a", "ATL", 14, False, False), ("b", "ATL", 15, False, False),
        ("c", "ATL", 20, True, False), ("d", "ATL", 20, False, True),
        ("e", "LAX", 20, False, False), ("f", "ATL", None, False, False),
        ("g", "JFK", 20, False, False)
    ], "flight_id STRING, origin_airport STRING, arr_delay INT, is_cancelled BOOLEAN, is_diverted BOOLEAN")
    flights = (
        flights.withColumn("flight_date", F.to_date(F.lit("2015-07-04")))
        .withColumn("sched_dep_utc", F.to_timestamp(F.lit("2015-07-04 15:30:00")))
        .withColumn("sched_arr_utc", F.to_timestamp(F.lit("2015-07-04 18:30:00")))
        .withColumn("day_of_week", F.lit(6))
        .withColumn("airline_code", F.lit("AA"))
        .withColumn("dest_airport", F.lit("SEA"))
        .withColumn("sched_dep_hour", F.lit(11))
        .withColumn("sched_arr_hhmm", F.lit(1130))
        .withColumn("scheduled_time", F.lit(180))
        .withColumn("distance", F.lit(1500))
        .withColumn("dep_delay", F.lit(5))
        .withColumn("weather_delay", F.lit(10))
    )
    weather = spark.createDataFrame([
        ("ATL", "2015-07-04 15:00:00", 20.0), ("JFK", "2015-07-04 15:00:00", None)
    ], "airport_code STRING, weather_utc STRING, temperature_c DOUBLE")
    weather = weather.withColumn("weather_utc", F.to_timestamp("weather_utc"))
    for column in WEATHER_COLUMNS[1:]:
        weather = weather.withColumn(column, F.lit(10.0))
    holidays = spark.createDataFrame([("2015-07-04",)], "holiday_date STRING")
    holidays = holidays.withColumn("holiday_date", F.to_date("holiday_date"))
    ml = {"delay_threshold_minutes": 15, "history_days": 30,
          "train_end": "2015-08-31", "validation_end": "2015-10-31"}
    training, log = make_training(flights, weather, holidays, ml)
    assert training.columns == list(DICTIONARY)
    assert not {"arr_delay", "dep_delay", "weather_delay", "is_cancelled", "is_diverted"}.intersection(training.columns)
    rows = training.orderBy("flight_id").collect()
    assert [(r.flight_id, r.target) for r in rows] == [("a", 0), ("b", 1)]
    assert all(r.is_weekend and r.is_holiday and r.split == "train" for r in rows)
    assert all(r.airline_flights_history == 0 and r.airline_delay_rate_history is None for r in rows)
    assert {r.exclusion_reason: r["count"] for r in log.collect()} == {
        "included": 2, "cancelled": 1, "diverted": 1, "no_weather": 1,
        "missing_target": 1, "incomplete_weather": 1
    }
    dictionary = make_dictionary(spark, training)
    assert {r.column_name: r.data_type for r in dictionary.collect()} == {
        f.name: f.dataType.simpleString() for f in training.schema.fields
    }