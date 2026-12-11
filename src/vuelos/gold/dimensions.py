from pyspark.sql import functions as F

from vuelos.common.config import table_name
from vuelos.gold.publish import publish_table

#Descripcion de cada columna de las 4 dimensiones
COMMENTS = {
    "dim_date": {
        "date_key": "Date key as integer yyyyMMdd",
        "full_date": "Calendar date",
        "year": "Year",
        "quarter": "Quarter (1-4)",
        "month": "Month (1-12)",
        "month_name": "Month name",
        "day": "Day of the month",
        "day_of_week": "Day of the week (1=Monday, 7=Sunday)",
        "day_name": "Day name",
        "is_weekend": "True if Saturday or Sunday",
        "is_holiday": "True if US federal holiday",
        "holiday_name": "Holiday name from Nager.Date"
    },
    "dim_airline": {
        "airline_code": "Airline IATA code",
        "airline_name": "Airline name"
    },
    "dim_airport": {
        "airport_code": "Airport IATA code",
        "airport_name": "Airport name",
        "city": "City",
        "state": "US state",
        "country": "Country",
        "latitude": "Latitude in degrees",
        "longitude": "Longitude in degrees",
        "has_weather": "True if hourly weather is available"
    },
    "dim_weather": {
        "weather_key": "Weather combination key. -1 = unknown",
        "precipitation_category": "Category of precipitation accumulated during the previous hour",
        "precipitation_rank": "Precipitation category order",
        "wind_category": "Wind speed category",
        "wind_rank": "Wind category order"
    }
}

#Una fila por dia del periodo, con feriado, fin de semana, mes, etc
def make_dim_date(spark, start_date, end_date, holidays):
    #genera todos los dias entre start_date y end_date 
    dates = spark.range(1).select(
        F.explode(
            F.sequence(
                F.to_date(F.lit(start_date)),
                F.to_date(F.lit(end_date))
            )
        ).alias("full_date")
    )

    holiday_days = holidays.select(
        F.col("holiday_date").alias("full_date"),
        "holiday_name"
    )

    # left join por fecha: si es feriado trae el nombre, si no queda vacío
    return dates.join(holiday_days, "full_date", "left").select(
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
        "holiday_name"
    )


#las aerolineas de Silver + la fila UNK
def make_dim_airline(spark, airlines, unknown_code, unknown_label):
    unknown = spark.createDataFrame(
        [(unknown_code, unknown_label)],
        "airline_code STRING, airline_name STRING"
    )

    return airlines.select(
        "airline_code", "airline_name"
    ).unionByName(unknown)


#los aeropuertos de Silver + has_weather + la fila UNK
def make_dim_airport(spark, airports, weather, unknown_code, unknown_label):
    with_weather = (
        weather.select("airport_code").distinct()
        .withColumn("has_weather", F.lit(True))
    )

    # left join: los que no tienen clima quedan con has_weather = False
    dim = (
        airports.join(with_weather, "airport_code", "left")
        .fillna(False, subset=["has_weather"])
        .select(*COMMENTS["dim_airport"])
    )

    unknown = spark.createDataFrame(
        [
            (unknown_code, unknown_label, None, None,
             None, None, None, False)
        ],
        """
        airport_code STRING,
        airport_name STRING,
        city STRING,
        state STRING,
        country STRING,
        latitude DOUBLE,
        longitude DOUBLE,
        has_weather BOOLEAN
        """
    )

    return dim.unionByName(unknown)


#Pasa mm de lluvia o km/h de viento a su categoria, con los cortes de settings.yaml 
def categorize(column, bins, labels):
    if len(labels) != len(bins) + 1:
        raise ValueError("Cantidad incorrecta de categorías")

    value = F.col(column)
    category = F.when(value <= bins[0], labels[0])

    for limit, label in zip(bins[1:], labels[1:]):
        category = category.when(value <= limit, label)

    return F.when(
        value.isNotNull(),
        category.otherwise(labels[-1])
    )


#12 combinaciones de lluvia (4) x viento (3) + la fila -1 (sin clima)
def make_dim_weather(
    spark, precipitation_labels, wind_labels,
    unknown_key, unknown_label
):
    rows = [
        (
            p * len(wind_labels) + w + 1,
            p_label, p + 1, w_label, w + 1
        )
        for p, p_label in enumerate(precipitation_labels)
        for w, w_label in enumerate(wind_labels)
    ]

    #agregamos la fila comodin: weather_key = -1, Unknown 
    rows.append(
        (unknown_key, unknown_label, 0, unknown_label, 0)
    )

    return spark.createDataFrame(
        rows,
        """
        weather_key INT,
        precipitation_category STRING,
        precipitation_rank INT,
        wind_category STRING,
        wind_rank INT
        """
    )


# (la principal, la llama el notebook g3a): arma las 4 dimensiones y las publica
def build_dimensions(spark, settings, batch_id):
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    read = lambda name: spark.table(
        table_name(settings, "silver", name)
    )

    period = settings["period"]
    unknown = settings["gold"]["unknown"]
    categories = settings["gold"]["weather_categories"]

    dimensions = {
        "dim_date": make_dim_date(
            spark,
            period["start_date"],
            period["end_date"],
            read("holidays")
        ),

        "dim_airline": make_dim_airline(
            spark,
            read("airlines"),
            unknown["code"],
            unknown["label"]
        ),

        "dim_airport": make_dim_airport(
            spark,
            read("airports"),
            read("weather_hourly"),
            unknown["code"],
            unknown["label"]
        ),

        "dim_weather": make_dim_weather(
            spark,
            categories["precipitation_mm"]["labels"],
            categories["wind_speed_kmh"]["labels"],
            unknown["weather_key"],
            unknown["label"]
        )
    }

    summary = {"batch_id": batch_id}

    #guarda cada dim en Gold con publish_table
    for name, df in dimensions.items():
        target = table_name(settings, "gold", name)

        summary[name] = publish_table(
            spark,
            df,
            target,
            f"Gold dimension: {name}",
            COMMENTS[name]
        )

    return summary
