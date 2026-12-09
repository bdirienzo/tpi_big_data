"""Consulta externa a Gold a través del SQL Warehouse.

La conexión se lee de variables de entorno (nunca del código):
    DATABRICKS_SERVER_HOSTNAME, DATABRICKS_HTTP_PATH y DATABRICKS_TOKEN.
"""
import os

from databricks import sql

CATALOG = os.environ.get("TPI_CATALOG", "tpi_vuelos_dev")

QUERIES = {
    "fact_flights": f"""
        SELECT flight_id, date_key, airline_code, origin_airport_code,
               dest_airport_code, weather_key, dep_delay, arr_delay, is_arr_delayed
        FROM {CATALOG}.gold.fact_flights
        LIMIT 10
    """,
    "ml_flight_delay_training": f"""
        SELECT flight_id, airline_code, origin_airport, dest_airport,
               precipitation_mm, wind_speed_kmh, target, split
        FROM {CATALOG}.gold.ml_flight_delay_training
        LIMIT 10
    """,
}


def main():
    with sql.connect(
        server_hostname=os.environ["DATABRICKS_SERVER_HOSTNAME"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    ) as connection, connection.cursor() as cursor:
        for name, query in QUERIES.items():
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            print(f"\n== {name} ==")
            print(" | ".join(columns))
            for row in cursor.fetchall():
                print(" | ".join(str(value) for value in row))


if __name__ == "__main__":
    main()