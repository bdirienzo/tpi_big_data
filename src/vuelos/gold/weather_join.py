from pyspark.sql import functions as F


#Une cada vuelo con el clima de su aeropuerto de origen a la hora de salida UTC. 
def join_weather(flights, weather):
    """Une vuelos y clima por aeropuerto y hora UTC."""

    flights = flights.withColumn(
        "dep_hour_utc",
        F.date_trunc("hour", "sched_dep_utc")
    )

    weather = (
        weather.withColumnRenamed("airport_code", "origin_airport")
        .withColumnRenamed("weather_utc", "dep_hour_utc")
        .withColumn("has_weather", F.lit(True))
    )

    # left join: si no hay clima el vuelo NO se pierde, queda con has_weather = False
    return (
        flights.join(
            weather, ["origin_airport", "dep_hour_utc"], "left"
        )
        .fillna(False, subset=["has_weather"])
    )