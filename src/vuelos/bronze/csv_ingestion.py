from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from vuelos.common.audit import add_audit_columns
from vuelos.common.config import landing_path, table_name
from vuelos.common.errors import error_row, errors_dataframe, write_errors

CORRUPT_COLUMN = "_corrupt_record"

# ---------------------------------------------------------------------------
# Contrato: columnas que esperamos en cada CSV
# ---------------------------------------------------------------------------

EXPECTED_COLUMNS = {
    "flights": [
        "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER",
        "TAIL_NUMBER", "ORIGIN_AIRPORT", "DESTINATION_AIRPORT",
        "SCHEDULED_DEPARTURE", "DEPARTURE_TIME", "DEPARTURE_DELAY", "TAXI_OUT",
        "WHEELS_OFF", "SCHEDULED_TIME", "ELAPSED_TIME", "AIR_TIME", "DISTANCE",
        "WHEELS_ON", "TAXI_IN", "SCHEDULED_ARRIVAL", "ARRIVAL_TIME",
        "ARRIVAL_DELAY", "DIVERTED", "CANCELLED", "CANCELLATION_REASON",
        "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY",
        "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
    ],
    "airlines": ["IATA_CODE", "AIRLINE"],
    "airports": [
        "IATA_CODE", "AIRPORT", "CITY", "STATE", "COUNTRY", "LATITUDE", "LONGITUDE",
    ],
}


def check_header(actual_columns, expected_columns):
    """
    Compara el encabezado leído con el esperado.

    Devuelve un diccionario con:
      missing    -> columnas esperadas que no vinieron (rompen el contrato)
      unexpected -> columnas que vinieron de más (se conservan: Bronze guarda tal cual)
    El orden de las columnas no importa.
    """
    actual = [c.strip() for c in actual_columns]
    missing = [c for c in expected_columns if c not in actual]
    unexpected = [c for c in actual if c not in expected_columns]
    return {"missing": missing, "unexpected": unexpected}


# ---------------------------------------------------------------------------
# Lectura y carga
# ---------------------------------------------------------------------------

def read_header(spark, path):
    """Lee solo el encabezado del CSV (sin inferir tipos)."""
    return spark.read.option("header", True).option("inferSchema", False).csv(path).columns


def string_schema(columns):
    """Esquema con todas las columnas como string, más la columna de registros corruptos."""
    fields = [StructField(c, StringType(), True) for c in columns]
    fields.append(StructField(CORRUPT_COLUMN, StringType(), True))
    return StructType(fields)


def read_csv_as_strings(spark, path, columns):
    """Lee el CSV completo como strings; las filas que no se pueden parsear quedan marcadas."""
    return (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
        .schema(string_schema(columns))
        .csv(path)
    )


def ingest_csv(spark, settings, file_key, batch_id):
    """
    Carga un CSV de Kaggle a bronze.<file_key>_raw.
    file_key es la clave del archivo en settings['landing']['files'] (flights, airlines, airports).
    Devuelve un resumen con las filas cargadas y rechazadas.
    """
    path = landing_path(settings, file_key)
    target = table_name(settings, "bronze", f"{file_key}_raw")
    source = f"kaggle:{settings['landing']['files'][file_key]}"

    # 1. Contrato: si falta una columna esperada, se registra y se frena la carga
    columns = read_header(spark, path)
    problems = check_header(columns, EXPECTED_COLUMNS[file_key])
    if problems["missing"]:
        message = f"Faltan columnas esperadas: {problems['missing']}"
        errors_df = errors_dataframe(
            spark, [error_row(file_key, "SCHEMA_MISMATCH", message, ",".join(columns))],
            source, batch_id,
        )
        write_errors(spark, settings, errors_df, file_key, batch_id)
        raise ValueError(f"{path}: {message}")

    # 2. Lectura tal cual + trazabilidad
    raw = read_csv_as_strings(spark, path, columns)
    raw = add_audit_columns(raw, source=source, batch_id=batch_id, include_file_path=True)

    # 3. Filas válidas -> tabla principal (full load, idempotente)
    valid = raw.filter(F.col(CORRUPT_COLUMN).isNull()).drop(CORRUPT_COLUMN)
    (
        valid.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    # 4. Filas mal formadas -> ingest_errors
    # Se incluyen los valores parseados en el mensaje: además de ser útil para auditar,
    # Spark no permite consultar un CSV leyendo solo la columna de corruptos.
    malformed = raw.filter(F.col(CORRUPT_COLUMN).isNotNull()).select(
        F.lit(file_key).alias("source_name"),
        F.lit("MALFORMED_ROW").alias("error_type"),
        F.concat(
            F.lit("Fila que no se pudo parsear. Valores leídos: "),
            F.to_json(F.struct(*[F.col(c) for c in columns])),
        ).alias("error_message"),
        F.col(CORRUPT_COLUMN).alias("raw_record"),
        "_source", "_ingested_at", "_batch_id",
    )
    rejected = write_errors(spark, settings, malformed, file_key, batch_id)

    return {
        "table": target,
        "rows_loaded": spark.table(target).count(),
        "rows_rejected": rejected,
        "unexpected_columns": problems["unexpected"],
        "batch_id": batch_id,
    }