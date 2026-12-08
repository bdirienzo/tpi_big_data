from pyspark.sql import functions as F


def build_airport_mapping(codes, start_date, end_date):
    """Construye las equivalencias vigentes durante el período."""

    start = F.to_date(
        "AIRPORT_START_DATE", "M/d/yyyy h:mm:ss a"
    )

    end = F.to_date(
        "AIRPORT_THRU_DATE", "M/d/yyyy h:mm:ss a"
    )

    valid = (
        codes
        .filter(
            (start <= F.lit(end_date).cast("date")) &
            (end.isNull() | (end >= F.lit(start_date).cast("date")))
        )
        .select("AIRPORT_ID", "AIRPORT")
        .distinct()
    )

    mapping = {}

    for row in valid.collect():
        code = row["AIRPORT_ID"]
        airport = row["AIRPORT"]

        if code in mapping and mapping[code] != airport:
            raise ValueError(f"Código ambiguo: {code}")

        mapping[code] = airport

    if not mapping:
        raise ValueError("No se encontraron equivalencias")

    return mapping


def normalize_airport_codes(df, mapping, columns):
    """Traduce los códigos numéricos y verifica su cobertura."""

    df = df.replace(mapping, subset=columns)

    for column in columns:
        unresolved = (
            df.filter(F.col(column).rlike("^[0-9]+$"))
            .select(column)
            .distinct()
            .collect()
        )

        if unresolved:
            codes = [row[column] for row in unresolved]
            raise ValueError(f"Códigos sin traducir: {codes}")

    return df