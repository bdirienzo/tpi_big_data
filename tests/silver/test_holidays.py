import json
from datetime import date

from vuelos.silver.holidays import clean_holidays


def holidays_raw(spark, holidays):
    return spark.createDataFrame([(2015, "US", json.dumps(holidays))],
                                 "year INT, country_code STRING, response_json STRING")


def test_solo_feriados_federales(spark):
    df = holidays_raw(spark, [
        {"date": "2015-01-01", "name": "New Year's Day", "countryCode": "US", "global": True},
        {"date": "2015-02-12", "name": "Lincoln's Birthday", "countryCode": "US", "global": False},
    ])
    rows = clean_holidays(df).collect()
    assert len(rows) == 1
    assert rows[0].holiday_date == date(2015, 1, 1)


def test_dos_feriados_el_mismo_dia_quedan_en_una_fila(spark):
    df = holidays_raw(spark, [
        {"date": "2015-10-12", "name": "Columbus Day", "countryCode": "US", "global": True},
        {"date": "2015-10-12", "name": "Indigenous Peoples' Day", "countryCode": "US", "global": True},
    ])
    rows = clean_holidays(df).collect()
    assert len(rows) == 1
    assert rows[0].holiday_name == "Columbus Day / Indigenous Peoples' Day"