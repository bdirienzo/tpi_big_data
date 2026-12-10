from datetime import date

from pyspark.sql import functions as F

from vuelos.silver.flights import clean_flights


COLUMNS = [
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK",
    "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER",
    "ORIGIN_AIRPORT", "DESTINATION_AIRPORT",
    "SCHEDULED_DEPARTURE", "SCHEDULED_TIME", "DISTANCE",
    "SCHEDULED_ARRIVAL", "DEPARTURE_DELAY", "ARRIVAL_DELAY",
    "DIVERTED", "CANCELLED", "CANCELLATION_REASON",
    "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY",
    "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY"
]

SCHEMA = ", ".join(f"{c} STRING" for c in COLUMNS)


def airports(spark):
    return spark.createDataFrame(
        [
            ("ANC", "America/Anchorage"),
            ("ATL", "America/New_York"),
            ("JFK", "America/New_York"),
            ("SEA", "America/Los_Angeles")
        ],
        "airport_code STRING, timezone STRING"
    )


def flight(dep, arr, dest="SEA", cancelled="0", arr_delay="-22"):
    return (
        "2015", "1", "1", "4", "AS", "98", "N407AS",
        "ANC", dest, dep, "205", "1448", arr,
        "-11", arr_delay, "0", cancelled,
        None, None, None, None, None, None
    )


def clean_one(spark, *rows):
    raw = spark.createDataFrame(list(rows), SCHEMA)
    df = clean_flights(raw, airports(spark))

    return (
        df.withColumn(
            "dep",
            F.date_format("sched_dep_ts", "yyyy-MM-dd HH:mm")
        )
        .withColumn(
            "dep_utc",
            F.date_format("sched_dep_utc", "yyyy-MM-dd HH:mm")
        )
        .withColumn(
            "arr_utc",
            F.date_format("sched_arr_utc", "yyyy-MM-dd HH:mm")
        )
        .first()
    )


def test_horario_local_y_utc(spark):
    """
    Convierte el horario hhmm a timestamp local y a UTC (Anchorage, invierno = UTC-9), y
    calcula la llegada UTC con la duración programada.
    """
    row = clean_one(spark, flight("5", "430"))

    assert row.flight_date == date(2015, 1, 1)
    assert row.dep == "2015-01-01 00:05"
    assert row.dep_utc == "2015-01-01 09:05"
    assert row.arr_utc == "2015-01-01 12:30"
    assert row.sched_dep_hour == 0
    assert row.sched_dep_hhmm == 5
    assert row.sched_arr_hhmm == 430


def test_horario_de_verano(spark):
    """En julio la conversión a UTC respeta el horario de verano (Anchorage = UTC-8)."""
    raw = spark.createDataFrame(
        [flight("1000", "1430")], SCHEMA
    ).withColumn("MONTH", F.lit("7"))

    df = clean_flights(raw, airports(spark))

    row = df.withColumn(
        "dep_utc",
        F.date_format("sched_dep_utc", "yyyy-MM-dd HH:mm")
    ).first()

    assert row.dep_utc == "2015-07-01 18:00"


def test_salida_2400(spark):
    """Una salida a las 2400 se interpreta como las 00:00 del día siguiente."""
    row = clean_one(spark, flight("2400", "430"))

    assert row.dep == "2015-01-02 00:00"
    assert row.dep_utc == "2015-01-02 09:00"
    assert row.sched_dep_hour == 0


def test_duplicado_exacto_se_elimina(spark):
    df = spark.createDataFrame(
        [flight("5", "430"), flight("5", "430")],
        SCHEMA
    )

    assert clean_flights(df, airports(spark)).count() == 1


def test_mismo_vuelo_distinto_destino_no_se_elimina(spark):
    """
    El mismo número de vuelo con distinto destino son dos vuelos: el destino forma parte
    del flight_id.
    """
    df = spark.createDataFrame(
        [
            flight("1435", "1827", dest="CLT"),
            flight("1435", "1500", dest="SJU")
        ],
        SCHEMA
    )

    assert clean_flights(df, airports(spark)).count() == 2