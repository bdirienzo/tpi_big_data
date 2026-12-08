import time
from datetime import date

import requests
from pyspark.sql import functions as F

from vuelos.common.api_requests import fetch_with_retries
from vuelos.common.audit import add_audit_columns
from vuelos.common.config import table_name
from vuelos.common.errors import error_row, errors_dataframe, write_errors

from vuelos.common.airport_codes import (
    build_airport_mapping,
    normalize_airport_codes
)


def select_top_airports(flights, airports, n=50):
    """Los n aeropuertos de origen con más vuelos, con sus coordenadas."""

    top = (
        flights
        .groupBy(F.col("ORIGIN_AIRPORT").alias("airport_code"))
        .agg(F.count("*").alias("n_flights"))
        .orderBy(F.desc("n_flights"), "airport_code")
        .limit(n)
    )

    coordinates = airports.select(
        F.col("IATA_CODE").alias("airport_code"),
        F.expr("try_cast(LATITUDE AS DOUBLE)").alias("latitude"),
        F.expr("try_cast(LONGITUDE AS DOUBLE)").alias("longitude"),
    )

    return top.join(coordinates, "airport_code", "left")


def estimate_api_cost(n_airports, start_date, end_date, n_variables):
    """Fórmula de la consigna: ubicaciones x (días / 14) x (variables / 10)."""
    days = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1
    if days <= 0:
        raise ValueError("Rango de fechas incorrecto")
    return n_airports * max(1, (days / 14) * (n_variables / 10))


def fetch_weather(airports, settings, fetch=fetch_with_retries, sleep=time.sleep):
    """Llama a la API por cada aeropuerto y separa respuestas exitosas y errores."""
    weather, period = settings["weather"], settings["period"]
    results, errors = [], []

    for airport in airports:
        code = airport["airport_code"]
        params = {
            "latitude": airport["latitude"],
            "longitude": airport["longitude"],
            "start_date": period["start_date"],
            "end_date": period["end_date"],
            "hourly": ",".join(weather["hourly_variables"]),
            "timezone": weather["timezone"],
        }
        response = fetch(requests.get, weather["api_url"], params,
                         weather["timeout_seconds"], weather["max_retries"])

        if response.error is None:
            results.append({"airport_code": code, "start_date": period["start_date"],
                            "end_date": period["end_date"], "response_json": response.text})
        else:
            errors.append(error_row("weather", "API_ERROR", f"{code}: {response.error}", response.text))

        sleep(weather["pause_seconds"])  # para no superar el límite de llamadas por minuto

    return results, errors


def ingest_weather(spark, settings, batch_id):
    """Ingesta completa del clima en Bronze."""

    target = table_name(settings, "bronze", "weather_raw")
    source = settings["weather"]["api_url"]
    period = settings["period"]

    flights = spark.table(
        table_name(settings, "bronze", "flights_raw")
    )

    airports = spark.table(
        table_name(settings, "bronze", "airports_raw")
    )

    # Leer la tabla de equivalencias
    airport_codes = spark.table(
        table_name(settings, "bronze", "airport_codes_raw")
    )

    # Construir el diccionario
    mapping = build_airport_mapping(
        airport_codes,
        settings["airport_codes"]["start_date"],
        settings["airport_codes"]["end_date"]
    )

    # Traducir los códigos antes de calcular el top 50
    flights = normalize_airport_codes(
        flights, mapping, ["ORIGIN_AIRPORT"]
    )

    top_airports = select_top_airports(
        flights,
        airports,
        settings["weather"]["top_n_airports"]
    ).collect()

    cost = estimate_api_cost(
        len(top_airports),
        period["start_date"],
        period["end_date"],
        len(settings["weather"]["hourly_variables"])
    )

    print(f"Consumo estimado de la API: {cost:.1f} de 10.000 llamadas diarias")

    results, errors = fetch_weather(top_airports, settings)

    write_errors(
        spark,
        settings,
        errors_dataframe(spark, errors, source, batch_id),
        "weather",
        batch_id
    )

    if results:
        schema = """
            airport_code STRING,
            start_date STRING,
            end_date STRING,
            response_json STRING
        """

        df = add_audit_columns(
            spark.createDataFrame(results, schema),
            source,
            batch_id
        )

        if not spark.catalog.tableExists(target):
            df.write.format("delta").saveAsTable(target)

        else:
            df.createOrReplaceTempView("new_weather")

            spark.sql(f"""
                MERGE INTO {target} AS old
                USING new_weather AS new
                ON old.airport_code = new.airport_code
                   AND old.start_date = new.start_date
                   AND old.end_date = new.end_date
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)

    if errors:
        raise RuntimeError(
            f"Falló la ingesta de {len(errors)} aeropuertos"
        )

    return {
        "airports_loaded": len(results),
        "estimated_api_cost": round(cost, 1),
        "batch_id": batch_id
    }

