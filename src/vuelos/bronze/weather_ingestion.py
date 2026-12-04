
import json
import time
from datetime import date

import requests
from pyspark.sql import functions as F

from vuelos.common.api_requests import fetch_with_retries
from vuelos.common.audit import add_audit_columns
from vuelos.common.config import table_name
from vuelos.common.errors import error_row, errors_dataframe, write_errors


def select_top_airports(flights, airports, n=50):
    """Selecciona provisionalmente los principales aeropuertos."""

    counts = (
        flights
        .filter(F.col("ORIGIN_AIRPORT").rlike("^[A-Z]{3}$"))
        .groupBy(F.col("ORIGIN_AIRPORT").alias("IATA_CODE"))
        .count()
        .withColumnRenamed("count", "n_flights")
        .orderBy(F.desc("n_flights"), "IATA_CODE")
        .limit(n)
    )

    coordinates = airports.select(
        "IATA_CODE",
        F.expr("try_cast(LATITUDE AS DOUBLE)").alias("latitude"),
        F.expr("try_cast(LONGITUDE AS DOUBLE)").alias("longitude")
    )

    return counts.join(coordinates, "IATA_CODE", "left")


def estimate_api_cost(n_airports, start_date, end_date, n_variables):
    """Estima el consumo de la API según la fórmula de la consigna."""

    days = (
        date.fromisoformat(end_date)
        - date.fromisoformat(start_date)
    ).days + 1

    if days <= 0:
        raise ValueError("Rango de fechas incorrecto")

    return n_airports * max(1, (days / 14) * (n_variables / 10))


def fetch_weather(airports, settings, fetch=fetch_with_retries,
                  sleep=time.sleep):
    """Consulta Open-Meteo y separa respuestas exitosas y errores."""

    weather = settings["weather"]
    start_date = settings["period"]["start_date"]
    end_date = settings["period"]["end_date"]

    results = []
    errors = []

    for airport in airports:
        code = airport["IATA_CODE"]

        if airport["latitude"] is None or airport["longitude"] is None:
            errors.append(error_row(
                "weather", "MISSING_COORDINATES",
                f"{code}: aeropuerto sin coordenadas"
            ))
            continue

        params = {
            "latitude": airport["latitude"],
            "longitude": airport["longitude"],
            "start_date": start_date,
            "end_date": end_date,
            "hourly": ",".join(weather["hourly_variables"]),
            "timezone": weather["timezone"]
        }

        response = fetch(
            requests.get,
            weather["api_url"],
            params,
            weather["timeout_seconds"],
            weather["max_retries"]
        )

        if response.error is not None:
            errors.append(error_row(
                "weather",
                "API_ERROR",
                f"{code}: {response.error}",
                response.text
            ))

        else:
            try:
                payload = json.loads(response.text)

                if not isinstance(payload, dict) or not payload.get("hourly"):
                    raise ValueError("Respuesta sin datos horarios")

                results.append({
                    "iata_code": code,
                    "start_date": start_date,
                    "end_date": end_date,
                    "raw_json": response.text
                })

            except ValueError as e:
                errors.append(error_row(
                    "weather",
                    "INVALID_JSON",
                    f"{code}: {e}",
                    response.text
                ))

        sleep(weather["pause_seconds"])

    return results, errors


def save_weather(spark, settings, results, batch_id):
    """Guarda las respuestas climáticas sin duplicarlas."""

    target = table_name(settings, "bronze", "weather_raw")

    schema = """
        iata_code STRING,
        start_date STRING,
        end_date STRING,
        raw_json STRING
    """

    df = spark.createDataFrame(results, schema)

    df = add_audit_columns(
        df,
        source=settings["weather"]["api_url"],
        batch_id=batch_id
    )

    if not spark.catalog.tableExists(target):
        df.write.format("delta").saveAsTable(target)

    else:
        df.createOrReplaceTempView("new_weather")

        spark.sql(f"""
            MERGE INTO {target} AS old
            USING new_weather AS new
            ON old.iata_code = new.iata_code
                AND old.start_date = new.start_date
                AND old.end_date = new.end_date
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)


def ingest_weather(spark, settings, batch_id):
    """Ejecuta la ingesta completa del clima en Bronze."""

    flights = spark.table(
        table_name(settings, "bronze", "flights_raw")
    )

    airports = spark.table(
        table_name(settings, "bronze", "airports_raw")
    )

    top_airports = select_top_airports(
    flights,
    airports,
    settings["weather"]["top_n_airports"]
    ).collect()

    cost = estimate_api_cost(
        len(top_airports),
        settings["period"]["start_date"],
        settings["period"]["end_date"],
        len(settings["weather"]["hourly_variables"])
    )

    print(f"Consumo estimado de la API: {cost:.1f}")

    if cost > settings["weather"]["max_api_cost"]:
        raise ValueError("Se supera el consumo permitido de la API")

    results, errors = fetch_weather(top_airports, settings)

    errors_df = errors_dataframe(
        spark,
        errors,
        settings["weather"]["api_url"],
        batch_id
    )

    write_errors(spark, settings, errors_df, "weather", batch_id)

    if results:
        save_weather(spark, settings, results, batch_id)

    if errors:
        raise RuntimeError(
            f"Falló la ingesta de {len(errors)} aeropuertos"
        )

    return {
        "airports_loaded": len(results),
        "airports_failed": len(errors),
        "estimated_api_cost": cost,
        "batch_id": batch_id
    }
