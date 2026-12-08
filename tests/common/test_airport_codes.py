import pytest

from vuelos.common.airport_codes import build_airport_mapping, normalize_airport_codes


SCHEMA = """
    AIRPORT_ID STRING,
    AIRPORT STRING,
    AIRPORT_START_DATE STRING,
    AIRPORT_THRU_DATE STRING
"""


def test_build_airport_mapping(spark):
    codes = spark.createDataFrame([
        ("10397", "ATL", "1/1/2000 12:00:00 AM", None),
        ("12478", "JFK", "1/1/2000 12:00:00 AM", None),
        ("11111", "ABC", "1/1/2000 12:00:00 AM", "1/1/2010 12:00:00 AM")
    ], SCHEMA)

    mapping = build_airport_mapping(codes, "2015-10-01", "2015-12-31")
    assert mapping == {"10397": "ATL", "12478": "JFK"}


def test_normalize_airport_codes(spark):
    flights = spark.createDataFrame([
        ("10397", "12478"), ("ATL", "LAX")
    ], ["ORIGIN_AIRPORT", "DESTINATION_AIRPORT"])

    result = normalize_airport_codes(
        flights, {"10397": "ATL", "12478": "JFK"},
        ["ORIGIN_AIRPORT", "DESTINATION_AIRPORT"]
    )
    assert set(result.collect()) == {("ATL", "JFK"), ("ATL", "LAX")}


def test_ambiguous_code(spark):
    codes = spark.createDataFrame([
        ("10397", "ATL", "1/1/2000 12:00:00 AM", None),
        ("10397", "JFK", "1/1/2000 12:00:00 AM", None)
    ], SCHEMA)

    with pytest.raises(ValueError, match="Código ambiguo"):
        build_airport_mapping(codes, "2015-10-01", "2015-12-31")


def test_unmapped_code(spark):
    flights = spark.createDataFrame([("99999",)], ["ORIGIN_AIRPORT"])
    with pytest.raises(ValueError, match="Códigos sin traducir"):
        normalize_airport_codes(flights, {"10397": "ATL"}, ["ORIGIN_AIRPORT"])


def test_normalization_preserves_rows_and_columns(spark):
    flights = spark.createDataFrame([
        (1, "10397", "JFK"), (2, "10397", "JFK"), (3, None, "ATL")
    ], "id INT, ORIGIN_AIRPORT STRING, DESTINATION_AIRPORT STRING")

    result = normalize_airport_codes(flights, {"10397": "ATL"}, ["ORIGIN_AIRPORT"])
    assert result.columns == flights.columns
    assert result.count() == flights.count()
    assert result.orderBy("id").collect() == [(1, "ATL", "JFK"), (2, "ATL", "JFK"), (3, None, "ATL")]
