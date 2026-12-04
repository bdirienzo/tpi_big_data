from vuelos.bronze.csv_ingestion import read_csv_as_strings


def test_read_csv_as_strings(spark, tmp_path):
    file = tmp_path / "flights.csv"

    file.write_text(
        "FLIGHT_NUMBER,ORIGIN_AIRPORT\n"
        "0012,ATL\n"
        "0025,JFK\n"
    )

    df = read_csv_as_strings(spark, str(file))

    assert df.count() == 2

    assert all(
        dtype == "string"
        for _, dtype in df.dtypes
    )

    assert df.filter("FLIGHT_NUMBER = '0012'").count() == 1