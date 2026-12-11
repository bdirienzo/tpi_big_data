import time
from datetime import date

import requests
from pyspark.sql import functions as F

from vuelos.common.api_requests import fetch_with_retries
from vuelos.common.audit import add_audit_columns
from vuelos.common.errors import error_row, errors_dataframe, write_errors
from vuelos.bronze.csv_ingestion import read_csv_as_strings
from vuelos.common.config import landing_path, table_name
from vuelos.common.airport_codes import build_airport_mapping, normalize_airport_codes


def select_top_airports(flights, airports, n=50):
    """Los n aeropuertos de origen con más vuelos, con sus coordenadas."""
    top = (
        flights.groupBy(F.col("ORIGIN_AIRPORT").alias("airport_code"))
        .agg(F.count("*").alias("n_flights"))
        .orderBy(F.desc("n_flights"), "airport_code").limit(n)
    )

    coordinates = airports.select( #de la tabla aeropuerto toma codigo, latitud, longitud
        F.col("IATA_CODE").alias("airport_code"),
        F.expr("try_cast(LATITUDE AS DOUBLE)").alias("latitude"),
        F.expr("try_cast(LONGITUDE AS DOUBLE)").alias("longitude")
    )

    return top.join(coordinates, "airport_code", "left")


def estimate_api_cost(n_airports, start_date, end_date, n_variables):
    #calcula cuantas llamadas "consume" el pedido a la API
    """Fórmula de la consigna: ubicaciones x (días / 14) x (variables / 10)."""
    days = (date.fromisoformat(end_date) - date.fromisoformat(start_date)).days + 1
    if days <= 0:
        raise ValueError("Rango de fechas incorrecto")
    return n_airports * max(1, (days / 14) * (n_variables / 10))


def fetch_weather(airports, settings, fetch=fetch_with_retries, sleep=time.sleep): #llama a fetch_with_retries en common/api_requests
    #recorre los 50 aeropuertos y le pide el clima de cada uno. Arma dos listas: results y errors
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
    """Ingesta del clima en Bronze."""
    target = table_name(settings, "bronze", "weather_raw")
    source = settings["weather"]["api_url"]
    period = settings["period"]

    # Se leen los CSV de landing (no las tablas de Bronze) para no esperar a b1a
    flights = read_csv_as_strings(spark, landing_path(settings, "flights"))
    airports = read_csv_as_strings(spark, landing_path(settings, "airports"))
    codes = read_csv_as_strings(spark, landing_path(settings, "airport_codes"))

    codes_period = settings["airport_codes"] #traduce los codigos de Octubre
    mapping = build_airport_mapping(codes, codes_period["start_date"], codes_period["end_date"])
    flights = normalize_airport_codes(flights, mapping, ["ORIGIN_AIRPORT"])

    top_airports = select_top_airports(
        flights, airports, settings["weather"]["top_n_airports"]
    ).collect()

    if not top_airports:
        raise RuntimeError("No hay aeropuertos para consultar")

    cost = estimate_api_cost(
        len(top_airports), period["start_date"], period["end_date"],
        len(settings["weather"]["hourly_variables"])
    )

    print(f"Consumo estimado de la API: {cost:.1f} de 10.000 llamadas diarias")

    results, errors = fetch_weather(top_airports, settings) #llama a fetch_weather --> devuelve results y errors

    if results:
        schema = "airport_code STRING, start_date STRING, end_date STRING, response_json STRING"
        df = add_audit_columns(spark.createDataFrame(results, schema), source, batch_id) #le agrega la auditoria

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

    if len(results) != len(top_airports):
        raise RuntimeError("La ingesta meteorológica quedó incompleta")

    return {
        "airports_loaded": len(results),
        "estimated_api_cost": round(cost, 1),
        "batch_id": batch_id
    }

