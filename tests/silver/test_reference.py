from vuelos.silver.reference import clean_airlines, clean_airports


def test_aerolineas_renombra_y_limpia_espacios(spark):
    df = spark.createDataFrame(
        [(" AA ", "American Airlines Inc.")],
        ["IATA_CODE", "AIRLINE"]
    )

    row = clean_airlines(df).first()

    assert row.airline_code == "AA"
    assert row.airline_name == "American Airlines Inc."


def test_aeropuertos(spark):
    df = spark.createDataFrame(
        [
            ("ATL", "Hartsfield", "Atlanta", "GA", "USA", "33.64", "-84.43"),
            ("LAX", "Los Angeles", "Los Angeles", "CA", "USA", "33.94", "-118.40"),
            ("ECP", "Panama City", "Panama City", "FL", "USA", None, None),
            ("ATL", "Hartsfield", "Atlanta", "GA", "USA", "33.64", "-84.43")
        ],
        [
            "IATA_CODE", "AIRPORT", "CITY", "STATE",
            "COUNTRY", "LATITUDE", "LONGITUDE"
        ]
    )

    result = {
        r.airport_code: r for r in clean_airports(df).collect()
    }

    assert len(result) == 3
    assert result["ATL"].latitude == 33.64
    assert result["ATL"].timezone == "America/New_York"
    assert result["LAX"].timezone == "America/Los_Angeles"
    assert result["ECP"].latitude is None
    assert result["ECP"].timezone is None
