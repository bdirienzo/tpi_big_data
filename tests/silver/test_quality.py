from vuelos.silver.quality import quality_checks


def results(
    spark,
    flight_ids=("a", "b"),
    origins=("ATL", "ATL"),
    weather_hours=(1, 2),
    airline_codes=("AA",),
    airport_codes=("ATL",)
):
    flights = spark.createDataFrame(
        [
            (
                fid, "2015-01-01", "2015-01-01 10:00",
                "2015-01-01 15:00", "AA", origin,
                False, False, 5
            )
            for fid, origin in zip(flight_ids, origins)
        ],
        """
        flight_id STRING, flight_date STRING,
        sched_dep_ts STRING, sched_dep_utc STRING,
        airline_code STRING, origin_airport STRING,
        is_cancelled BOOLEAN, is_diverted BOOLEAN,
        arr_delay INT
        """
    )

    airlines = spark.createDataFrame(
        [(code, "American") for code in airline_codes],
        "airline_code STRING, airline_name STRING"
    )

    airports = spark.createDataFrame(
        [(code,) for code in airport_codes],
        "airport_code STRING"
    )

    weather = spark.createDataFrame(
        [
            ( "ATL", f"2015-01-01 {h:02d}:00" )
            for h in weather_hours
        ],
        "airport_code STRING, weather_utc STRING"
    )

    holidays = spark.createDataFrame(
        [("2015-01-01", "New Year's Day", "US")],
        "holiday_date STRING, holiday_name STRING, country_code STRING"
    )

    return {
        name: failed
        for _, name, failed, _, _ in quality_checks(
            flights, airlines, airports, weather, holidays, 1
        )
    }


def test_datos_correctos_pasan_todos_los_controles(spark):
    assert all(
        failed == 0
        for failed in results(spark).values()
    )


def test_detecta_flight_id_repetido(spark):
    assert results(
        spark, flight_ids=("a", "a")
    )["flight_id_unico"] == 1


def test_detecta_horas_de_clima_duplicadas(spark):
    assert results(
        spark, weather_hours=(1, 1)
    )["sin_horas_duplicadas"] == 1
