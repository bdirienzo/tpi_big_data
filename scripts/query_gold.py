"""Consulta externa a Gold a través del SQL Warehouse.

Muestra las primeras filas de cada tabla del modelo estrella (Gold A)
y de la tabla de machine learning (Gold B).

La conexión se lee de variables de entorno (nunca del código):
    DATABRICKS_SERVER_HOSTNAME, DATABRICKS_HTTP_PATH y DATABRICKS_TOKEN.
"""
import os

from databricks import sql

CATALOG = os.environ.get("TPI_CATALOG", "tpi_vuelos_dev")
ROWS = 5

TABLES = [
    "dim_date",
    "dim_airline",
    "dim_airport",
    "dim_weather",
    "fact_flights",
    "ml_flight_delay_training",
]


def main():
    with sql.connect(
        server_hostname=os.environ["DATABRICKS_SERVER_HOSTNAME"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    ) as connection, connection.cursor() as cursor:
        for table in TABLES:
            cursor.execute(f"SELECT * FROM {CATALOG}.gold.{table} LIMIT {ROWS}")
            columns = [column[0] for column in cursor.description]
            print(f"\n== {table} ==")
            print(" | ".join(columns))
            for row in cursor.fetchall():
                print(" | ".join(str(value) for value in row))


if __name__ == "__main__":
    main()