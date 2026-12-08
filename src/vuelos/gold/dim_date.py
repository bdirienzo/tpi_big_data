from pyspark.sql import functions as F

from vuelos.common.config import table_name
from vuelos.gold.publish import publish_table

TABLE_COMMENT = "Date dimension: one row per day of the period, with US federal holidays."

COLUMN_COMMENTS = {
    "date_key": "Date key as integer yyyyMMdd (e.g. 20150704)",
    "full_date": "Calendar date",
    "year": "Year",
    "quarter": "Quarter (1 to 4)",
    "month": "Month (1 to 12)",
    "month_name": "Month name",
    "day": "Day of the month",
    "day_of_week": "Day of the week, 1 = Monday ... 7 = Sunday (same as silver.flights)",
    "day_name": "Day of the week name",
    "is_weekend": "True if Saturday or Sunday",
    "is_holiday": "True if US federal holiday (source: Nager.Date)",
    "holiday_name": "Holiday name; null if not a holiday",
}


def make_dim_date(spark, start_date, end_date, holidays):
    dates = spark.range(1).select(
        F.explode(F.sequence(F.to_date(F.lit(start_date)), F.to_date(F.lit(end_date)))).alias("full_date")
    )
    holiday_days = holidays.select(F.col("holiday_date").alias("full_date"), "holiday_name")

    return (
        dates
        .join(holiday_days, "full_date", "left")
        .select(
            F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
            "full_date",
            F.year("full_date").alias("year"),
            F.quarter("full_date").alias("quarter"),
            F.month("full_date").alias("month"),
            F.date_format("full_date", "MMMM").alias("month_name"),
            F.dayofmonth("full_date").alias("day"),
            (F.expr("weekday(full_date)") + 1).alias("day_of_week"),
            F.date_format("full_date", "EEEE").alias("day_name"),
            (F.expr("weekday(full_date)") >= 5).alias("is_weekend"),
            F.col("holiday_name").isNotNull().alias("is_holiday"),
            "holiday_name",
        )
    )


def build_dim_date(spark, settings, batch_id):
    period = settings["period"]
    holidays = spark.table(table_name(settings, "silver", "holidays"))
    target = table_name(settings, "gold", "dim_date")

    df = make_dim_date(spark, period["start_date"], period["end_date"], holidays)
    rows = publish_table(spark, df, target, TABLE_COMMENT, COLUMN_COMMENTS)

    return {"table": target, "rows": rows, "holidays": df.filter("is_holiday").count(), "batch_id": batch_id}