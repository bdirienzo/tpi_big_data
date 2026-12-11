from pyspark.sql import functions as F

from vuelos.common.config import table_name

#Calculamos los 17 controles y devolvemos la lista. 

def quality_checks(flights, airlines, airports, weather, holidays, expected_airports):
    completed = ~F.col("is_cancelled") & ~F.col("is_diverted")

    # Controles sobre vuelos en una sola agregación
    f = flights.agg(
        F.count("*").alias("total"),
        F.countDistinct("flight_id").alias("unique_ids"),
        F.count(F.when(
            F.col("flight_date").isNull() |
            F.col("sched_dep_ts").isNull(), 1
        )).alias("missing_date"),
        F.count(F.when(
            F.col("sched_dep_utc").isNull(), 1
        )).alias("missing_utc"),
        F.count(F.when(completed, 1)).alias("completed"),
        F.count(F.when(
            completed & F.col("arr_delay").isNull(), 1
        )).alias("missing_delay")
    ).first()

    # Controles de tablas de referencia
    a = airlines.agg(
        F.count("*").alias("total"),
        F.countDistinct("airline_code").alias("unique_ids")
    ).first()

    ap = airports.agg(
        F.count("*").alias("total"),
        F.countDistinct("airport_code").alias("unique_ids")
    ).first()

    # Controles sobre clima
    w = weather.agg(
        F.count("*").alias("total"),
        F.countDistinct(
            F.struct("airport_code", "weather_utc")
        ).alias("unique_hours"),
        F.countDistinct("airport_code").alias("airports"),
        F.count(F.when(
            F.col("weather_utc").isNull(), 1
        )).alias("missing_utc"),
        F.count(F.when(
            F.col("airport_code").isNull(), 1
        )).alias("missing_airport")
    ).first()

    # Integridad de referencias
    unknown_airlines = flights.join(
        airlines.select("airline_code"),
        "airline_code", "left_anti"
    ).count()

    unknown_origins = flights.join(
        airports.select(
            F.col("airport_code").alias("origin_airport")
        ),
        "origin_airport", "left_anti"
    ).count()

    return [
        ("flights", "flights_no_vacia",
         int(f.total == 0), 1, True),

        ("flights", "flight_id_unico",
         f.total - f.unique_ids, f.total, True),

        ("flights", "fecha_y_hora_no_nulas",
         f.missing_date, f.total, True),

        ("flights", "salida_utc_no_nula",
         f.missing_utc, f.total, False),

        ("flights", "aerolinea_existe",
         unknown_airlines, f.total, True),

        ("flights", "origen_existe_en_airports",
         unknown_origins, f.total, False),

        ("flights", "arr_delay_en_vuelos_completados",
         f.missing_delay, f.completed, False),

        ("airlines", "airlines_no_vacia",
         int(a.total == 0), 1, True),

        ("airlines", "airline_code_unico",
         a.total - a.unique_ids, a.total, True),

        ("airports", "airports_no_vacia",
         int(ap.total == 0), 1, True),

        ("airports", "airport_code_unico",
         ap.total - ap.unique_ids, ap.total, True),

        ("weather_hourly", "weather_no_vacia",
         int(w.total == 0), 1, True),

        ("weather_hourly", "sin_horas_duplicadas",
         w.total - w.unique_hours, w.total, True),

        ("weather_hourly", "hora_utc_no_nula",
         w.missing_utc, w.total, True),

        ("weather_hourly", "airport_code_no_nulo",
         w.missing_airport, w.total, True),

        ("weather_hourly", "aeropuertos_con_clima",
         max(expected_airports - w.airports, 0),
         expected_airports, True),

        ("holidays", "holidays_no_vacia",
         int(holidays.limit(1).count() == 0), 1, True)
    ]


def build_silver_quality(spark, settings, batch_id):
    read = lambda name: spark.table(
        table_name(settings, "silver", name)
    )

    checks = quality_checks( #corremos los 17 controles sobre las 5 tablas Silver 
        read("flights"),
        read("airlines"),
        read("airports"),
        read("weather_hourly"),
        read("holidays"),
        settings["weather"]["top_n_airports"]
    )

    rows = [
        (t, c, int(failed), int(total), failed == 0, critical)
        for t, c, failed, total, critical in checks
    ]

    schema = """
        table_name STRING,
        check_name STRING,
        failed_rows BIGINT,
        total_rows BIGINT,
        passed BOOLEAN,
        critical BOOLEAN
    """

    results = (
        spark.createDataFrame(rows, schema)
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("checked_at", F.current_timestamp())
    )

    target = table_name(settings, "silver", "dq_results")

    if not spark.catalog.tableExists(target): #si dq_results no existe, la crea 
        results.write.format("delta").saveAsTable(target)
    else:
        results.write.format("delta").mode("overwrite") \
            .option("replaceWhere", f"_batch_id = '{batch_id}'") \
            .saveAsTable(target)

    failed_critical = [ #lista de controles criticos que fallaron
        c for t, c, failed, total, critical in checks
        if critical and failed > 0
    ]

    if failed_critical:
        raise RuntimeError(
            f"Fallaron controles críticos: {failed_critical}"
        )

    return {
        "table": target,
        "checks": len(checks),
        "passed": sum(r[4] for r in rows),
        "batch_id": batch_id
    }
