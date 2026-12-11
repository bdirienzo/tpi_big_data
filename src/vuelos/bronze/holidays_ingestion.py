from datetime import date

import requests

from vuelos.common.api_requests import fetch_with_retries
from vuelos.common.audit import add_audit_columns
from vuelos.common.config import table_name
from vuelos.common.errors import error_row, errors_dataframe, write_errors


def fetch_holidays(settings, fetch=fetch_with_retries):
    """Consulta los feriados de cada año del período y conserva el JSON original."""
    holidays = settings["holidays"]
    start_year = date.fromisoformat(settings["period"]["start_date"]).year
    end_year = date.fromisoformat(settings["period"]["end_date"]).year
    results, errors = [], [] # separa lo que anduvo de lo que falló

    for year in range(start_year, end_year + 1):
        url = f"{holidays['api_url']}/{year}/{holidays['country']}"
        response = fetch(requests.get, url, {}, holidays["timeout_seconds"], holidays["max_retries"])

        if response.error is None: #si la respuesta no tiene error, va a results 
            results.append({"year": year, "country_code": holidays["country"], "response_json": response.text})
        else:
            errors.append(error_row("holidays", "API_ERROR", f"{year}: {response.error}", response.text))

    return results, errors


def ingest_holidays(spark, settings, batch_id):
    """Ingesta de feriados en Bronze."""
    target = table_name(settings, "bronze", "holidays_raw")
    source = settings["holidays"]["api_url"]

    results, errors = fetch_holidays(settings)
    write_errors(spark, settings, errors_dataframe(spark, errors, source, batch_id), "holidays", batch_id) #anota los errores en ingest_errors

    if errors or not results: # si falló, corta ANTES de guardar
        raise RuntimeError("Falló la ingesta de feriados; no se reemplazó la tabla")

    schema = "year INT, country_code STRING, response_json STRING"
    df = add_audit_columns(spark.createDataFrame(results, schema), source, batch_id) #le agrega la auditoria --> common/audit.py
    df.write.format("delta").mode("overwrite").saveAsTable(target)
    #guardamos con overwrite: reemplaza holidays_raw entera

    return {"table": target, "years_loaded": len(results), "batch_id": batch_id}