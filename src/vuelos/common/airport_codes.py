from pyspark.sql import functions as F

from vuelos.common.config import table_name


def build_airport_mapping(codes, start_date, end_date):
    """Construye las equivalencias vigentes durante el período."""
    start = F.to_date("AIRPORT_START_DATE", "M/d/yyyy h:mm:ss a")
    end = F.to_date("AIRPORT_THRU_DATE", "M/d/yyyy h:mm:ss a")

#Se queda solo con los codigos vigentes en el periodo
    valid = (
        codes.filter(
            (start <= F.lit(end_date).cast("date")) &
            (end.isNull() | (end >= F.lit(start_date).cast("date")))
        )
        .select("AIRPORT_ID", "AIRPORT").distinct()
    )

    mapping = {}
    for row in valid.collect():
        code, airport = row["AIRPORT_ID"], row["AIRPORT"]
        #si un numero apunta a dos aeropuertos distintos, falla
        if code in mapping and mapping[code] != airport:
            raise ValueError(f"Código ambiguo: {code}")
        mapping[code] = airport

    if not mapping:
        raise ValueError("No se encontraron equivalencias")

    return mapping




#Lee bronze.airport_code_raw y arma la equivalencia
def load_airport_mapping(spark, settings):
    codes = spark.table(table_name(settings, "bronze", "airport_codes_raw"))
    period = settings["airport_codes"]
    return build_airport_mapping(codes, period["start_date"], period["end_date"])


def normalize_airport_codes(df, mapping, columns):
    """Traduce los códigos mediante un broadcast join y verifica su cobertura."""
    reference = df.sparkSession.createDataFrame(
        list(mapping.items()), "_airport_id STRING, _iata STRING"
    )

    for column in columns:
        df = (
            df.join(F.broadcast(reference), df[column] == reference["_airport_id"], "left")
            .withColumn(column, F.coalesce(F.col("_iata"), F.col(column)))
            .drop("_airport_id", "_iata")
        )

        unresolved = (
            df.filter(F.col(column).rlike("^[0-9]+$"))
            .select(column).distinct().collect()
        )
        if unresolved:
            codes = [row[column] for row in unresolved]
            raise ValueError(f"Códigos sin traducir: {codes}")

    return df
