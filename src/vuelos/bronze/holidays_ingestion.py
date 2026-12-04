
import json
from datetime import date

import requests

from vuelos.common.api_requests import fetch_with_retries
from vuelos.common.audit import add_audit_columns
from vuelos.common.config import table_name
from vuelos.common.errors import error_row, errors_dataframe, write_errors


def fetch_holidays(settings, fetch=fetch_with_retries):
    """Consulta los feriados y conserva el JSON original."""

    holidays = settings["holidays"]
    country = holidays["country"]

    start_year = date.fromisoformat(
        settings["period"]["start_date"]
    ).year

    end_year = date.fromisoformat(
        settings["period"]["end_date"]
    ).year

    results = []
    errors = []

    for year in range(start_year, end_year + 1):

        url = f"{holidays['api_url']}/{year}/{country}"

        response = fetch(
            requests.get,
            url,
            {},
            holidays["timeout_seconds"],
            holidays["max_retries"]
        )

        if response.error is not None:
            errors.append(error_row(
                "holidays",
                "API_ERROR",
                f"{year}: {response.error}",
                response.text
            ))
            continue

        try:
            payload = json.loads(response.text)

            if not isinstance(payload, list) or not payload:
                raise ValueError("Respuesta sin feriados")

            results.append({
                "year": year,
                "country_code": country,
                "raw_json": response.text
            })

        except ValueError as e:
            errors.append(error_row(
                "holidays",
                "INVALID_JSON",
                f"{year}: {e}",
                response.text
            ))

    return results, errors


def ingest_holidays(spark, settings, batch_id):
    """Ejecuta la ingesta de feriados en Bronze."""

    target = table_name(settings, "bronze", "holidays_raw")
    source = settings["holidays"]["api_url"]

    results, errors = fetch_holidays(settings)

    # Registrar errores de ingesta
    errors_df = errors_dataframe(
        spark, errors, source, batch_id
    )

    write_errors(
        spark, settings, errors_df, "holidays", batch_id
    )

    if errors or not results:
        raise RuntimeError("Falló la ingesta de feriados")

    # Conservar el JSON original
    schema = """
        year INT,
        country_code STRING,
        raw_json STRING
    """

    df = spark.createDataFrame(results, schema)

    df = add_audit_columns(
        df,
        source=source,
        batch_id=batch_id
    )

    # Guardar mediante Full Load
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target)
    )

    return {
        "table": target,
        "years_loaded": len(results),
        "batch_id": batch_id
    }
