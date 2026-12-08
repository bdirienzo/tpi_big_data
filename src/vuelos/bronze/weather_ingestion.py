import time
from datetime import date

import requests
from pyspark.sql import functions as F

from vuelos.common.api_requests import fetch_with_retries
from vuelos.common.audit import add_audit_columns
from vuelos.common.config import table_name
from vuelos.common.errors import error_row, errors_dataframe, write_errors
from vuelos.common.airport_codes import load_airport_mapping, normalize_airport_codes


def select_top_airports(flights, airports, n=50):
    """Los n aeropuertos de origen con más vuelos, con sus coordenadas."""
    top = (
        flights.groupBy(F.col("ORIGIN_AIRPORT").alias("airport_code"))
        .agg(F.count("*").alias("n_flights"))
        .orderBy(F.desc("n_flights"), "airport_code").limit(n)
    )

    coordinates = airports.select(
        F.col("IATA_CODE").alias("airport_code"),
        F.expr("try_cast(LATITUDE AS DOUBLE)").alias("latitude"),
        F.expr("try_cast(LONGITUDE AS DOUBLE)").alias("longitude")
    )

    return top.join(coordinates, "airport_code", "left")


def estimate_api_cost(n_airports, start_date, end_date, n_variables):
    """Fórmula de la consigna: ubicaciones x (días / 14) x (variables / 10)."""
    days = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1
    if days <= 0:
        raise ValueError("Rango de fechas incorrecto")
    return n_airports * max(1, (days / 14) * (n_variables / 10))


def pending_airports(spark, target, airports, period, batch_id):
    """En una reparación, recupera solo los aeropuertos pendientes del mismo lote."""
    if not spark.catalog.tableExists(target):
        return airports

    loaded = (
        spark.table(target)
        .filter(
            (F.col("start_date") == period["start_date"]) &
            (F.col("end_date") == period["end_date"]) &
            (F.col("_batch_id") == batch_id)
        )
        .select("airport_code").distinct().collect()
    )
    loaded_codes = {row.airport_code for row in loaded}
    return [airport for airport in airports if airport["airport_code"] not in loaded_codes]


def fetch_weather(airports, settings, fetch=fetch_with_retries, sleep=time.sleep):
    """Llama a la API por cada aeropuerto y separa respuestas exitosas y errores."""
    weather, period = settings["weather"], settings["period"]
    results, errors = [], []

    for airport in airports:
        code = airport["airport_code"]
        if airport["latitude"] is None or airport["longitude"] is None:
            errors.append(error_row("weather", "MISSING_COORDINATES", f"{code}: sin coordenadas"))
            continue

        params = {
            "latitude": airport["latitude"],
            "longitude": airport["longitude"],
            "start_date": period["start_date"],
            "end_date": period["end_date"],
            "hourly": ",".join(weather["hourly_variables"]),
            "timezone": weather["timezone"]
        }
        response = fetch(requests.get, weather["api_url"], params,
                         weather["timeout_seconds"], weather["max_retries"])

        if response.error is None:
            results.append({"airport_code": code, "start_date": period["start_date"],
                            "end_date": period["end_date"], "response_json": response.text})
        else:
            errors.append(error_row("weather", "API_ERROR", f"{code}: {response.error}", response.text))

        sleep(weather["pause_seconds"])

    return results, errors


def ingest_weather(spark, settings, batch_id):
    """Ingesta del clima en Bronze, con recuperación de cargas parciales."""
    target = table_name(settings, "bronze", "weather_raw")
    source = settings["weather"]["api_url"]
    period = settings["period"]

    flights = spark.table(table_name(settings, "bronze", "flights_raw"))
    airports = spark.table(table_name(settings, "bronze", "airports_raw"))

    mapping = load_airport_mapping(spark, settings)
    flights = normalize_airport_codes(flights, mapping, ["ORIGIN_AIRPORT"])

    top_airports = select_top_airports(
        flights, airports, settings["weather"]["top_n_airports"]
    ).collect()

    if not top_airports:
        raise RuntimeError("No hay aeropuertos para consultar")

    pending = pending_airports(spark, target, top_airports, period, batch_id)
    reused = len(top_airports) - len(pending)
    cost = estimate_api_cost(
        len(pending), period["start_date"], period["end_date"],
        len(settings["weather"]["hourly_variables"])
    )

    print(f"Aeropuertos reutilizados del lote: {reused}")
    print(f"Consumo estimado de la API: {cost:.1f} de 10.000 llamadas diarias")

    results, errors = fetch_weather(pending, settings)

    if results:
        schema = "airport_code STRING, start_date STRING, end_date STRING, response_json STRING"
        df = add_audit_columns(spark.createDataFrame(results, schema), source, batch_id)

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

    write_errors(
        spark, settings, errors_dataframe(spark, errors, source, batch_id),
        "weather", batch_id
    )

    if errors:
        raise RuntimeError(f"Falló la ingesta de {len(errors)} aeropuertos")

    if reused + len(results) != len(top_airports):
        raise RuntimeError("La ingesta meteorológica quedó incompleta")

    return {
        "airports_loaded": reused + len(results),
        "airports_fetched": len(results),
        "airports_reused": reused,
        "estimated_api_cost": round(cost, 1),
        "batch_id": batch_id
    }
