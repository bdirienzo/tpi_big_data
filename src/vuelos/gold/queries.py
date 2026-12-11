from vuelos.common.config import REPO_ROOT

#Carpeta sql del repo, donde estan las 3 queries
QUERIES_DIR = REPO_ROOT / "sql"


#Lee todos los archivos .sql de la carpeta sql/
def load_queries(folder=QUERIES_DIR):
    return {path.stem: path.read_text(encoding="utf-8") for path in sorted(folder.glob("*.sql"))}


# (la principal, la llama el notebook g3c): se para en el esquema gold y corre cada consulta
def run_queries(spark, settings):
    spark.sql(f"USE CATALOG {settings['catalog']}")
    spark.sql(f"USE SCHEMA {settings['schemas']['gold']}")
    return {name: spark.sql(query.strip().rstrip(";")) for name, query in load_queries().items()}