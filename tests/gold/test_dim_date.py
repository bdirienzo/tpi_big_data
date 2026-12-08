from datetime import date

from vuelos.gold.dim_date import make_dim_date


def dim_date(spark):
    holidays = spark.createDataFrame([(date(2015, 7, 4), "Independence Day", "US")],
                                     "holiday_date DATE, holiday_name STRING, country_code STRING")
    return make_dim_date(spark, "2015-01-01", "2015-12-31", holidays)


def test_one_row_per_day_of_the_year(spark):
    df = dim_date(spark)
    assert df.count() == 365
    assert df.select("date_key").distinct().count() == 365


def test_holiday_is_flagged(spark):
    row = dim_date(spark).filter("date_key = 20150704").first()
    assert row.is_holiday is True
    assert row.holiday_name == "Independence Day"
    assert row.day_of_week == 6
    assert row.is_weekend is True


def test_regular_day_is_not_a_holiday(spark):
    row = dim_date(spark).filter("date_key = 20150105").first()
    assert row.is_holiday is False
    assert row.holiday_name is None
    assert row.day_of_week == 1
    assert row.is_weekend is False