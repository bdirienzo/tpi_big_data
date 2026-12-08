from pyspark.sql import functions as F

from vuelos.gold.dim_weather import make_dim_weather
from vuelos.gold.fact_flights import make_fact_flights, orphan_counts
from vuelos.gold.weather_join import join_weather


PRECIPITATION_LABELS = ["No rain", "Light", "Moderate", "Heavy"]
WIND_LABELS = ["Calm", "Moderate", "Strong"]

GOLD = {
    "unknown": {
        "code": "UNK",
        "label": "Unknown",
        "weather_key": -1
    },
    "weather_categories": {
        "precipitation_mm": {
            "bins": [0.0, 1.0, 4.0],
            "labels": PRECIPITATION_LABELS
        },
        "wind_speed_kmh": {
            "bins": [20.0, 40.0],
            "labels": WIND_LABELS
        }
    }
}

FLIGHT_SCHEMA = """
    flight_id STRING,
    flight_date STRING,
    airline_code STRING,
    flight_number INT,
    tail_number STRING,
    origin_airport STRING,
    dest_airport STRING,
    sched_dep_ts STRING,
    sched_dep_utc STRING,
    sched_dep_hour INT,
    scheduled_time INT,
    distance INT,
    dep_delay INT,
    arr_delay INT,
    is_cancelled BOOLEAN,
    is_diverted BOOLEAN,
    cancellation_reason STRING,
    air_system_delay INT,
    security_delay INT,
    airline_delay INT,
    late_aircraft_delay INT,
    weather_delay INT
"""


def flight(
    flight_id, origin="ATL", arr_delay=0,
    cancelled=False, diverted=False
):
    return (
        flight_id, "2015-01-01", "AA", 1, "N1",
        origin, "LAX",
        "2015-01-01 10:30:00",
        "2015-01-01 15:30:00",
        10, 300, 1946,
        0, arr_delay, cancelled, diverted,
        None, None, None, None, None, None
    )


def dimensions(spark):
    airlines = spark.createDataFrame(
        [("AA",), ("UNK",)], "airline_code STRING"
    )

    airports = spark.createDataFrame(
        [("ATL",), ("LAX",), ("UNK",)], "airport_code STRING"
    )

    weather = make_dim_weather(
        spark, PRECIPITATION_LABELS,
        WIND_LABELS, -1, "Unknown"
    )

    return airlines, airports, weather


def fact(spark, *rows, precipitation=0.0, wind=10.0):
    flights = (
        spark.createDataFrame(list(rows), FLIGHT_SCHEMA)
        .withColumn("flight_date", F.to_date("flight_date"))
        .withColumn("sched_dep_ts", F.to_timestamp("sched_dep_ts"))
        .withColumn("sched_dep_utc", F.to_timestamp("sched_dep_utc"))
    )

    weather = (
        spark.createDataFrame(
            [("ATL", "2015-01-01 15:00:00", precipitation, wind)],
            """
            airport_code STRING, weather_utc STRING,
            precipitation_mm DOUBLE, wind_speed_kmh DOUBLE
            """
        )
        .withColumn("weather_utc", F.to_timestamp("weather_utc"))
    )

    airlines, airports, dim_weather = dimensions(spark)

    df = make_fact_flights(
        flights, weather, airlines,
        airports, dim_weather, GOLD, 15
    )

    return {r.flight_id: r for r in df.collect()}


def test_arrival_delay_flag_uses_threshold(spark):
    rows = fact(
        spark,
        flight("a", arr_delay=14),
        flight("b", arr_delay=15),
        flight("c", arr_delay=16)
    )

    assert [rows[f].is_arr_delayed for f in "abc"] == [0, 1, 1]


def test_cancelled_flight_has_null_arrival_flag(spark):
    row = fact(
        spark, flight("a", arr_delay=20, cancelled=True)
    )["a"]

    assert row.is_arr_delayed is None
    assert row.is_dep_delayed is None
    assert row.is_cancelled == 1


def test_diverted_flight(spark):
    row = fact(
        spark, flight("a", arr_delay=20, diverted=True)
    )["a"]

    assert row.is_arr_delayed is None
    assert row.is_diverted == 1


def test_weather_key_matches_categories(spark):
    row = fact(
        spark, flight("a"), precipitation=4.1, wind=40.0
    )["a"]

    assert row.weather_key == 11
    assert row.date_key == 20150101


def test_flight_without_weather_gets_unknown_key(spark):
    row = fact(spark, flight("a", origin="LAX"))["a"]

    assert row.weather_key == -1
    assert row.origin_airport_code == "LAX"


def test_unknown_airport(spark):
    row = fact(spark, flight("a", origin="XXX"))["a"]

    assert row.origin_airport_code == "UNK"
    assert row.weather_key == -1


def test_join_weather_utc(spark):
    flights = (
        spark.createDataFrame(
            [
                ("a", "ATL", "2015-11-01 05:30:00"),
                ("b", "ATL", "2015-11-01 06:30:00"),
                ("c", "LAX", "2015-11-01 05:30:00")
            ],
            """
            flight_id STRING, origin_airport STRING,
            sched_dep_utc STRING
            """
        )
        .withColumn("sched_dep_utc", F.to_timestamp("sched_dep_utc"))
    )

    weather = (
        spark.createDataFrame(
            [
                ("ATL", "2015-11-01 05:00:00", 10.0),
                ("ATL", "2015-11-01 06:00:00", 20.0)
            ],
            """
            airport_code STRING, weather_utc STRING,
            temperature_c DOUBLE
            """
        )
        .withColumn("weather_utc", F.to_timestamp("weather_utc"))
    )

    result = join_weather(flights, weather).collect()
    rows = {r.flight_id: r for r in result}

    assert len(result) == 3

    assert rows["a"].temperature_c == 10.0
    assert rows["b"].temperature_c == 20.0
    assert rows["c"].temperature_c is None

    assert rows["a"].has_weather is True
    assert rows["c"].has_weather is False


def test_orphan_counts_detect_missing_date(spark):
    airlines, airports, dim_weather = dimensions(spark)

    fact_df = spark.createDataFrame(
        [(20150101, "AA", "ATL", "LAX", -1)],
        """
        date_key INT, airline_code STRING,
        origin_airport_code STRING,
        dest_airport_code STRING, weather_key INT
        """
    )

    dim_date = spark.createDataFrame(
        [(20150102,)], "date_key INT"
    )

    orphans = orphan_counts(
        fact_df, dim_date, airlines, airports, dim_weather
    )

    assert orphans == {
        "date_key": 1,
        "airline_code": 0,
        "origin_airport_code": 0,
        "dest_airport_code": 0,
        "weather_key": 0
    }
