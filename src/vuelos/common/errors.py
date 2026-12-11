from pyspark.sql.types import StringType, StructField, StructType

from vuelos.common.audit import add_audit_columns
from vuelos.common.config import table_name

#nombre de la tabla donde guardamos los errores 
ERRORS_TABLE = "ingest_errors"

# Columnas propias del error (las de auditoría se agregan con add_audit_columns)
ERROR_SCHEMA = StructType([
    StructField("source_name", StringType(), True),    # flights, airports, weather, ...
    StructField("error_type", StringType(), True),     # MALFORMED_ROW, HTTP_ERROR, ...
    StructField("error_message", StringType(), True),  # detalle legible
    StructField("raw_record", StringType(), True),     # contenido crudo que falló
])

ERROR_COLUMNS = [f.name for f in ERROR_SCHEMA.fields] + ["_source", "_ingested_at", "_batch_id"]


def ensure_errors_table(spark, settings):
    """Crea la tabla de errores si todavía no existe."""
    target = table_name(settings, "bronze", ERRORS_TABLE)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target} (
            source_name   STRING    COMMENT 'Fuente que se estaba ingestando',
            error_type    STRING    COMMENT 'Tipo de error',
            error_message STRING    COMMENT 'Detalle del error',
            raw_record    STRING    COMMENT 'Contenido crudo que no se pudo ingestar',
            _source       STRING    COMMENT 'Origen del dato (archivo o URL)',
            _ingested_at  TIMESTAMP COMMENT 'Momento de la carga',
            _batch_id     STRING    COMMENT 'Lote (corrida del Job)'
        )
        USING DELTA
        PARTITIONED BY (source_name)
        COMMENT 'Registro de lo que no pudo ingestarse a Bronze y por qué (dead-letter)'
    """)
    return target


def error_row(source_name, error_type, error_message, raw_record=None):
    """Arma un error como diccionario, para fuentes que no son DataFrames (APIs, archivos)."""
    return {
        "source_name": source_name,
        "error_type": error_type,
        "error_message": error_message,
        "raw_record": raw_record,
    }


def errors_dataframe(spark, rows, source, batch_id):
    """Convierte una lista de error_row(...) en un DataFrame con columnas de auditoría."""
    df = spark.createDataFrame(rows, schema=ERROR_SCHEMA)
    return add_audit_columns(df, source=source, batch_id=batch_id)


def write_errors(spark, settings, errors_df, source_name, batch_id):
    """
    Escribe los errores de una fuente y un lote, reemplazando los que ya hubiera
    para esa misma fuente y lote. Devuelve cuántos errores quedaron registrados.
    """
    target = ensure_errors_table(spark, settings)
    condition = f"source_name = '{source_name}' AND _batch_id = '{batch_id}'"

    (
        errors_df.select(*ERROR_COLUMNS)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", condition)
        .saveAsTable(target)
    )
    return spark.table(target).where(condition).count()