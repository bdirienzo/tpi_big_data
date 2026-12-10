import json
from datetime import date

from vuelos.silver.holidays import clean_holidays


def holidays_raw(spark, holidays):
    return spark.createDataFrame([(2015, "US", json.dumps(holidays))],
                                 "year INT, country_code STRING, response_json STRING")


def test_solo_feriados_federales(spark):
    """
    Solo se conservan los feriados nacionales (global = true); los regionales se
    descartan.
    """
    df = holidays_raw(spark, [
        {"date": "2015-01-01", "name": "New Year's Day", "countryCode": "US", "global": True},
        {"date": "2015-02-12", "name": "Lincoln's Birthday", "countryCode": "US", "global": False},
    ])
    rows = clean_holidays(df).collect()
    assert len(rows) == 1
    assert rows[0].holiday_date == date(2015, 1, 1)