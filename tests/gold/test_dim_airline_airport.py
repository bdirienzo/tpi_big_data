from vuelos.gold.dim_airline import make_dim_airline
from vuelos.gold.dim_airport import make_dim_airport


def test_dim_airline_adds_unknown_row(spark):
    airlines = spark.createDataFrame([("AA", "American Airlines")], "airline_code STRING, airline_name STRING")
    rows = {r.airline_code: r.airline_name for r in make_dim_airline(spark, airlines, "UNK", "Unknown").collect()}
    assert rows == {"AA": "American Airlines", "UNK": "Unknown"}


def test_dim_airport_flags_airports_with_weather(spark):
    airports = spark.createDataFrame(
        [("ATL", "Atlanta Intl", "Atlanta", "GA", "USA", 33.6, -84.4),
         ("ABQ", "Albuquerque Intl", "Albuquerque", "NM", "USA", 35.0, -106.6)],
        "airport_code STRING, airport_name STRING, city STRING, state STRING, country STRING, "
        "latitude DOUBLE, longitude DOUBLE")
    weather = spark.createDataFrame([("ATL", 1), ("ATL", 2)], "airport_code STRING, weather_hour INT")

    rows = {r.airport_code: r for r in make_dim_airport(spark, airports, weather, "UNK", "Unknown").collect()}

    assert len(rows) == 3
    assert rows["ATL"].has_weather is True
    assert rows["ABQ"].has_weather is False
    assert rows["UNK"].airport_name == "Unknown"
    assert rows["UNK"].has_weather is False