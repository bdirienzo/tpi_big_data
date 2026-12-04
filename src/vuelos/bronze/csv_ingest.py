from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from vuelos.bronze import csv_contract
from vuelos.bronze.errors import error_row, errors_dataframe, write_errors
from vuelos.common.audit import add_audit_columns
from vuelos.common.config import landing_path, table_name

CORRUPT = csv_contract.CORRUPT_COLUMN


def read_header(spark, path):
    """Lee solo el encabezado del CSV (sin inferir tipos)."""
    return spark.read.option("header", True).option("inferSchema", False).csv(path).columns


def string_schema(columns):
    """Esquema con todas las columnas como string, más la columna de registros corruptos."""
    fields = [StructField(c, StringType(), True) for c in columns]
    fields.append(StructField(CORRUPT, StringType(), True))
    return StructType(fields)


def read_csv_as_strings(spark, path, columns):
    """Lee el CSV completo como strings; las filas que no se pueden parsear quedan marcadas."""
    return (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT)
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
    problems = csv_contract.check_header(columns, csv_contract.EXPECTED_COLUMNS[file_key])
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
    valid = raw.filter(F.col(CORRUPT).isNull()).drop(CORRUPT)
    (
        valid.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    # 4. Filas mal formadas -> ingest_errors
    # Se incluyen los valores parseados en el mensaje: además de ser útil para auditar,
    # Spark no permite consultar un CSV leyendo solo la columna de corruptos.
    malformed = raw.filter(F.col(CORRUPT).isNotNull()).select(
        F.lit(file_key).alias("source_name"),
        F.lit("MALFORMED_ROW").alias("error_type"),
        F.concat(
            F.lit("Fila que no se pudo parsear. Valores leídos: "),
            F.to_json(F.struct(*[F.col(c) for c in columns])),
        ).alias("error_message"),
        F.col(CORRUPT).alias("raw_record"),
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