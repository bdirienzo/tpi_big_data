from vuelos.common.audit import add_audit_columns
from vuelos.common.config import landing_path, table_name
from vuelos.common.errors import error_row, errors_dataframe, write_errors


def read_csv_as_strings(spark, path):
    """Lee el CSV conservando todas las columnas como String."""
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "FAILFAST")
        .csv(path)
    )


def ingest_csv(spark, settings, file_key, batch_id):
    """Ingesta un archivo CSV en la capa Bronze."""
    
    path = landing_path(settings, file_key) #arma la ruta del csv en el volumen
    target = table_name(settings, "bronze", f"{file_key}_raw")
    provider = "bts" if file_key == "airport_codes" else "kaggle"
    source = f"{provider}:{settings['landing']['files'][file_key]}"

    try:
        # 1. Leer el archivo original
        df = read_csv_as_strings(spark, path) #llama read_csv_as_strings

        # 2. Verificar que no esté vacío
        if not df.take(1):
            raise ValueError(f"El archivo {path} está vacío")

        # 3. Agregar metadatos de auditoría
        df = add_audit_columns(
            df,
            source=source,
            batch_id=batch_id,
            include_file_path=True
        )

        # 4. Guardar en Bronze mediante Full Load
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target)
        )

    except Exception as e:
        # 5. Registrar el error y detener la tarea
        errors = errors_dataframe(
            spark,
            [error_row(file_key, "CSV_INGESTION_ERROR", str(e))],
            source,
            batch_id
        )

        write_errors(spark, settings, errors, file_key, batch_id)

        raise

    return {
        "table": target,
        "rows_loaded": spark.table(target).count(),
        "batch_id": batch_id
    }
