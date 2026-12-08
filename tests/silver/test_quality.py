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

    return {
        name: failed
        for _, name, failed, _, _ in quality_checks(
            flights, airlines, airports, weather, 1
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


def test_detecta_flight_id_nulo(spark):
    assert results(
        spark, flight_ids=("a", None)
    )["flight_id_unico"] == 1


def test_detecta_origen_desconocido(spark):
    assert results(
        spark, origins=("ATL", "10397")
    )["origen_existe_en_airports"] == 1


def test_detecta_horas_de_clima_duplicadas(spark):
    assert results(
        spark, weather_hours=(1, 1)
    )["sin_horas_duplicadas"] == 1


def test_detecta_tabla_vuelos_vacia(spark):
    assert results(
        spark, flight_ids=()
    )["flights_no_vacia"] == 1


def test_detecta_tabla_clima_vacia(spark):
    checks = results(spark, weather_hours=())

    assert checks["weather_no_vacia"] == 1
    assert checks["aeropuertos_con_clima"] == 1


def test_detecta_aerolineas_duplicadas(spark):
    assert results(
        spark, airline_codes=("AA", "AA")
    )["airline_code_unico"] == 1


def test_detecta_aeropuertos_duplicados(spark):
    assert results(
        spark, airport_codes=("ATL", "ATL")
    )["airport_code_unico"] == 1


def test_detecta_aerolineas_vacias(spark):
    assert results(
        spark, airline_codes=()
    )["airlines_no_vacia"] == 1


def test_detecta_aeropuertos_vacios(spark):
    assert results(
        spark, airport_codes=()
    )["airports_no_vacia"] == 1
