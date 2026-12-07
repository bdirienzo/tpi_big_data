from pyspark.sql import functions as F

from vuelos.common.config import table_name


def quality_checks(flights, airlines, airports, weather, expected_airports):
    """
    Controles de calidad de Silver. Cada control es:
    (tabla, nombre del control, filas que fallan, filas totales, es crítico).
    Los críticos detienen el pipeline; los informativos solo se registran.
    """
    n_flights, n_weather, n_airports = flights.count(), weather.count(), airports.count()
    completed = flights.filter(~F.col("is_cancelled") & ~F.col("is_diverted"))
    weather_airports = weather.select("airport_code").distinct().count()

    return [
        ("flights", "flight_id_unico",
         n_flights - flights.select("flight_id").distinct().count(), n_flights, True),
        ("flights", "fecha_y_hora_no_nulas",
         flights.filter(F.col("flight_date").isNull() | F.col("sched_dep_ts").isNull()).count(), n_flights, True),
        ("flights", "aerolinea_existe",
         flights.join(airlines, "airline_code", "left_anti").count(), n_flights, True),
        ("flights", "origen_existe_en_airports",  # informativo: fallan los códigos numéricos de octubre
         flights.join(airports.withColumnRenamed("airport_code", "origin_airport"), "origin_airport", "left_anti").count(),
         n_flights, False),
        ("flights", "arr_delay_en_vuelos_completados",
         completed.filter(F.col("arr_delay").isNull()).count(), n_flights, False),
        ("airports", "airport_code_unico",
         n_airports - airports.select("airport_code").distinct().count(), n_airports, True),
        ("weather_hourly", "sin_horas_duplicadas",
         n_weather - weather.select("airport_code", "weather_date", "weather_hour").distinct().count(), n_weather, True),
        ("weather_hourly", "aeropuertos_con_clima",
         max(expected_airports - weather_airports, 0), expected_airports, True),
    ]


def build_silver_quality(spark, settings, batch_id):
    """Corre los controles, los guarda en silver.dq_results y falla si algún control crítico no pasa."""
    read = lambda name: spark.table(table_name(settings, "silver", name))
    checks = quality_checks(read("flights"), read("airlines"), read("airports"), read("weather_hourly"),
                            settings["weather"]["top_n_airports"])

    rows = [(t, c, int(failed), int(total), failed == 0, critical) for t, c, failed, total, critical in checks]
    schema = "table_name STRING, check_name STRING, failed_rows BIGINT, total_rows BIGINT, passed BOOLEAN, critical BOOLEAN"
    results = (spark.createDataFrame(rows, schema)
               .withColumn("_batch_id", F.lit(batch_id))
               .withColumn("checked_at", F.current_timestamp()))

    # Se guarda el historial de todas las corridas; re-ejecutar el mismo lote reemplaza sus filas
    target = table_name(settings, "silver", "dq_results")
    if not spark.catalog.tableExists(target):
        results.write.format("delta").saveAsTable(target)
    else:
        results.write.format("delta").mode("overwrite").option("replaceWhere", f"_batch_id = '{batch_id}'").saveAsTable(target)

    failed_critical = [c for t, c, failed, total, critical in checks if critical and failed > 0]
    if failed_critical:
        raise RuntimeError(f"Fallaron controles críticos de calidad: {failed_critical}")

    return {"table": target, "checks": len(checks), "passed": sum(r[4] for r in rows), "batch_id": batch_id}