# Nombre de columna: descripción, origen, disponibilidad

DICTIONARY = {
    "flight_id": ("Identificador único del vuelo", "Silver Flights", "Antes del vuelo"),
    "flight_date": ("Fecha programada del vuelo", "Kaggle", "Antes del vuelo"),
    "sched_dep_utc": ("Salida programada en UTC", "Silver Flights", "Antes del vuelo"),

    "month": ("Mes del vuelo", "Kaggle", "Antes del vuelo"),
    "day_of_week": ("Día de la semana", "Kaggle", "Antes del vuelo"),
    "is_weekend": ("Indicador de fin de semana", "Calendario", "Antes del vuelo"),
    "is_holiday": ("Indicador de feriado federal", "Nager.Date", "Antes del vuelo"),

    "airline_code": ("Código de aerolínea", "Kaggle", "Antes del vuelo"),
    "origin_airport": ("Aeropuerto de origen", "Kaggle", "Antes del vuelo"),
    "dest_airport": ("Aeropuerto de destino", "Kaggle", "Antes del vuelo"),
    "sched_dep_hour": ("Hora local programada de salida", "Kaggle", "Antes del vuelo"),
    "sched_arr_hhmm": ("Hora local programada de llegada", "Kaggle", "Antes del vuelo"),
    "scheduled_time": ("Duración programada en minutos", "Kaggle", "Antes del vuelo"),
    "distance": ("Distancia en millas", "Kaggle", "Antes del vuelo"),

    "temperature_c": ("Temperatura en grados Celsius", "Open-Meteo", "Pronóstico perfecto"),
    "precipitation_mm": ("Precipitación acumulada de la hora anterior", "Open-Meteo", "Pronóstico perfecto"),
    "snowfall_cm": ("Nieve acumulada de la hora anterior", "Open-Meteo", "Pronóstico perfecto"),
    "wind_speed_kmh": ("Velocidad del viento", "Open-Meteo", "Pronóstico perfecto"),
    "wind_gusts_kmh": ("Ráfagas de viento", "Open-Meteo", "Pronóstico perfecto"),
    "cloud_cover_pct": ("Porcentaje de nubosidad", "Open-Meteo", "Pronóstico perfecto"),

    "airline_flights_history": ("Cantidad histórica de vuelos de la aerolínea", "Silver Flights", "Historial previo"),
    "airline_delay_rate_history": ("Tasa histórica de retrasos de la aerolínea", "Silver Flights", "Historial previo"),
    "origin_flights_history": ("Cantidad histórica de vuelos del origen", "Silver Flights", "Historial previo"),
    "origin_delay_rate_history": ("Tasa histórica de retrasos del origen", "Silver Flights", "Historial previo"),

    "target": ("Llegada demorada según el umbral configurado", "Kaggle", "Después del vuelo"),
    "split": ("Partición temporal del dataset", "Configuración", "Antes del vuelo")
}

#Devuelve solo la descripcion de cada columna
def column_comments():
    return {
        name: info[0]
        for name, info in DICTIONARY.items()
    }


#Arma la tabla gold.ml_dictionary 
def make_dictionary(spark, df):
    rows = [
        (
            field.name,
            field.dataType.simpleString(),
            *DICTIONARY[field.name]
        )
        for field in df.schema.fields
    ]

    return spark.createDataFrame(
        rows,
        """
        column_name STRING,
        data_type STRING,
        description STRING,
        source STRING,
        availability STRING
        """
    )
