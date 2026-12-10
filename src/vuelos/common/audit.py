"""
Utilidades de auditoría y trazabilidad.

Cada carga a bronze lleva columnas de control que dicen de dónde vino el dato,
cuándo se cargó y en qué lote. Además, el hash de fila permite identificar
cada registro y eliminar duplicados sin comparar columna por columna.
"""

import uuid

from pyspark.sql import functions as F


def new_batch_id():
    """Genera un identificador único para el lote de carga."""
    return uuid.uuid4().hex


def add_audit_columns(df, source, batch_id, include_file_path=False):
    """
    Agrega las columnas de trazabilidad:
      _source       -> de dónde vino el dato (ej: 'kaggle:flights.csv' o la URL de la API)
      _ingested_at  -> fecha y hora de la carga
      _batch_id     -> lote al que pertenece la fila
      _source_file  -> (opcional) ruta exacta del archivo leído
    """
    result = df.withColumn("_source", F.lit(source))
    result = result.withColumn("_ingested_at", F.current_timestamp())
    result = result.withColumn("_batch_id", F.lit(batch_id))

    if include_file_path:
        # _metadata.file_path la completa Databricks al leer archivos
        result = result.withColumn("_source_file", F.col("_metadata.file_path"))

    return result


def add_row_hash(df, columns, hash_column="_row_hash"):
    """
    Agrega un hash SHA-256 calculado sobre las columnas indicadas.

    Los nulos se reemplazan por un marcador para que el hash sea consistente:
    sin esto, ('A', null) y (null, 'A') podrían dar el mismo resultado.
    """
    parts = []
    for column in columns:
        value = F.coalesce(F.col(column).cast("string"), F.lit("<NULL>"))
        parts.append(value)

    joined = F.concat_ws("||", *parts)
    return df.withColumn(hash_column, F.sha2(joined, 256))