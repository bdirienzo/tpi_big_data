from datetime import date

from pyspark.sql import functions as F

from vuelos.silver.flights import clean_flights

COLUMNS = ["YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER",
           "ORIGIN_AIRPORT", "DESTINATION_AIRPORT", "SCHEDULED_DEPARTURE", "SCHEDULED_TIME", "DISTANCE",
           "SCHEDULED_ARRIVAL", "DEPARTURE_DELAY", "ARRIVAL_DELAY", "DIVERTED", "CANCELLED",
           "CANCELLATION_REASON", "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY",
           "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY"]

# En Bronze todas las columnas son texto
SCHEMA = ", ".join(f"{c} STRING" for c in COLUMNS)


def flight(dep, arr, dest="SEA", cancelled="0", arr_delay="-22"):
    """Un vuelo de Bronze (todo texto) con los valores que importan en cada test."""
    return ("2015", "1", "1", "4", "AS", "98", "N407AS", "ANC", dest, dep, "205", "1448", arr,
            "-11", arr_delay, "0", cancelled, None, None, None, None, None, None)


def clean_one(spark, *rows):
    """Limpia los vuelos y devuelve la primera fila con los horarios como texto
    (así el resultado no depende de la zona horaria de la compu que corre el test)."""
    df = clean_flights(spark.createDataFrame(list(rows), SCHEMA))
    return df.withColumn("dep", F.date_format("sched_dep_ts", "yyyy-MM-dd HH:mm")) \
             .withColumn("arr", F.date_format("sched_arr_ts", "yyyy-MM-dd HH:mm")).first()


def test_horario_hhmm_a_timestamp(spark):
    row = clean_one(spark, flight("5", "430"))
    assert row.flight_date == date(2015, 1, 1)
    assert row.dep == "2015-01-01 00:05"
    assert