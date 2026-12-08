from vuelos.common.config import REPO_ROOT

QUERIES_DIR = REPO_ROOT / "sql"


def load_queries(folder=QUERIES_DIR):
    return {path.stem: path.read_text(encoding="utf-8") for path in sorted(folder.glob("*.sql"))}


def run_queries(spark, settings):
    spark.sql(f"USE CATALOG {settings['catalog']}")
    spark.sql(f"USE SCHEMA {settings['schemas']['gold']}")
    return {name: spark.sql(query.strip().rstrip(";")) for name, query in load_queries().items()}