"""
Setup de Unity Catalog parametrizado.

Todos los nombres (catálogo, storage, credencial, ubicación externa, principals)
salen de conf/settings.yaml, así no hay nada escrito a mano en el código.
Las sentencias usan IF NOT EXISTS: correr el setup varias veces no rompe nada.

Requisito previo (no se puede hacer con SQL): la storage credential
se crea desde la UI de Catálogo usando el Access Connector de Azure.
"""


def storage_url(uc, folder=""):
    """Arma la URL abfss del contenedor, opcionalmente con una carpeta."""
    base = f"abfss://{uc['container']}@{uc['storage_account']}.dfs.core.windows.net/"
    return base + folder


def quote(name):
    """Pone el nombre entre acentos invertidos, como pide SQL para principals y objetos."""
    return f"`{name}`"


def build_setup_statements(settings):
    """Devuelve la lista de sentencias SQL del setup, en el orden en que hay que correrlas."""
    uc = settings["unity_catalog"]
    catalog = settings["catalog"]
    location = uc["external_location"]
    credential = uc["storage_credential"]
    bronze = settings["schemas"]["bronze"]
    gold = settings["schemas"]["gold"]
    volume = settings["landing"]["volume"]

    statements = []

    # 1. Ubicación externa sobre el contenedor
    statements.append(
        f"CREATE EXTERNAL LOCATION IF NOT EXISTS {quote(location)} "
        f"URL '{storage_url(uc)}' "
        f"WITH (STORAGE CREDENTIAL {quote(credential)})"
    )

    # 2. Catálogo, con sus tablas administradas en catalog/<nombre del catálogo>
    managed = storage_url(uc, f"{uc['catalog_folder']}/{catalog}")
    statements.append(
        f"CREATE CATALOG IF NOT EXISTS {quote(catalog)} MANAGED LOCATION '{managed}'"
    )

    # 3. Un esquema por capa
    for layer in ("bronze", "silver", "gold"):
        schema = settings["schemas"][layer]
        statements.append(f"CREATE SCHEMA IF NOT EXISTS {quote(catalog)}.{quote(schema)}")

    # 4. Volumen para los CSV de Kaggle
    statements.append(
        f"CREATE EXTERNAL VOLUME IF NOT EXISTS {quote(catalog)}.{quote(bronze)}.{quote(volume)} "
        f"LOCATION '{storage_url(uc, uc['landing_folder'])}'"
    )

    # 5. Equipo: todos los permisos
    for principal in uc["team_principals"]:
        p = quote(principal)
        statements.append(f"GRANT ALL PRIVILEGES ON STORAGE CREDENTIAL {quote(credential)} TO {p}")
        statements.append(f"GRANT ALL PRIVILEGES ON EXTERNAL LOCATION {quote(location)} TO {p}")
        statements.append(f"GRANT ALL PRIVILEGES ON CATALOG {quote(catalog)} TO {p}")

    # 6. Service principal con el que corre el Job
    if uc.get("job_principal"):
        statements.append(
            f"GRANT ALL PRIVILEGES ON CATALOG {quote(catalog)} TO {quote(uc['job_principal'])}"
        )

    # 7. Cátedra: solo lectura de gold
    for principal in uc.get("reader_principals") or []:
        p = quote(principal)
        statements.append(f"GRANT USE CATALOG ON CATALOG {quote(catalog)} TO {p}")
        statements.append(f"GRANT USE SCHEMA, SELECT ON SCHEMA {quote(catalog)}.{quote(gold)} TO {p}")

    return statements


def run_statements(spark, statements):
    """Ejecuta las sentencias una por una y las muestra, para que quede registro en la salida."""
    for statement in statements:
        print(statement)
        spark.sql(statement)
    return len(statements)