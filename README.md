# TPI Vuelos Domésticos – Procesamiento de Big Data

Pipeline Medallion en Azure Databricks que integra los vuelos domésticos de EE.UU. de 2015 (Kaggle) con clima horario (Open-Meteo) y publica dos productos Gold: un modelo estrella para analítica de puntualidad y una tabla de entrenamiento para predecir retrasos de 15 minutos o más.

## Arquitectura

```
Fuentes                Bronze                  Silver                     Gold
-------                ------                  ------                     ----
Kaggle CSV  ──┐        tal cual llegan +       validados, tipados,        fact_flights + dimensiones
(flights,     ├──────► metadatos de carga ───► claves y granularidad ───► ml_flight_delay_training
airlines,     │        (_source, _ingested_at, conformadas
airports)     │        _batch_id) + rechazos
Open-Meteo ───┘
API REST
```

Todo el código corre desde este repositorio, conectado al workspace como Git folder, y se orquesta con un Job de Lakeflow Jobs.

## Infraestructura

Todos los recursos están en un único Resource Group, región **Brazil South**:

| Recurso | Nombre | Para qué |
|---|---|---|
| Resource Group | `rg-tpi-vuelos` | Agrupa toda la infraestructura del TP |
| Storage Account (ADLS Gen2) | `sttpivuelos` | Contenedor `vuelos`: `landing/` (CSV) y `catalog/` (tablas) |
| Access Connector | `adac-tpi-vuelos` | Identidad con rol *Storage Blob Data Contributor* sobre el storage |
| Azure Databricks | `dbw-tpi-vuelos` | Workspace Premium con Unity Catalog |

En Unity Catalog:

- Storage credential: `cred_tpi_vuelos` (usa el Access Connector)
- External location: `ext_tpi_vuelos` → `abfss://vuelos@sttpivuelos.dfs.core.windows.net/`
- Catálogo: `tpi_vuelos_dev`, con un esquema por capa: `bronze`, `silver`, `gold`
- Volumen: `tpi_vuelos_dev.bronze.landing` → CSV de Kaggle
- Grupo `tpi-vuelos-equipo` (los 4 integrantes): todos los permisos sobre credencial, ubicación externa y catálogo
- Service principal `sp-tpi-vuelos-job`: identidad con la que corre el Job

## Estructura del repositorio

```
conf/settings.yaml        Configuración (catálogo, fechas, aeropuertos, variables de clima, Unity Catalog)
src/vuelos/common/        Lógica compartida: configuración, auditoría, setup de Unity Catalog y llamadas a APIs
src/vuelos/bronze/        Ingesta
src/vuelos/silver/        Limpieza y conformado
src/vuelos/gold/          Modelo estrella y tabla de ML
notebooks/                Puntos de entrada delgados que ejecuta el Job (una carpeta por capa)
notebooks/setup/          Setup de Unity Catalog parametrizado (lee conf/settings.yaml)
sql/                      Consultas analíticas sobre Gold
tests/                    Pruebas de la lógica de transformación
```

## Cómo desplegar

1. Crear en Azure, en el mismo Resource Group y región: el Storage Account con espacio de nombres jerárquico, el contenedor `vuelos`, el Access Connector y el workspace de Databricks (Premium).
2. Asignar al Access Connector el rol **Storage Blob Data Contributor** sobre el Storage Account.
3. En Databricks, crear la storage credential `cred_tpi_vuelos` con el ID del Access Connector (Catálogo → Datos externos → Credenciales).
4. Crear el grupo `tpi-vuelos-equipo` (Configuración → Identidad y acceso → Grupos) y agregar a los integrantes. Completar los nombres en la sección `unity_catalog` de `conf/settings.yaml`.
5. Ejecutar el notebook `notebooks/setup/s0_setup_unity_catalog`: crea la external location, el catálogo, los esquemas, el volumen y los permisos a partir de la configuración. Es idempotente (`IF NOT EXISTS`) y acepta el parámetro `catalog` para crear otro entorno.
6. Descargar el dataset *2015 Flight Delays and Cancellations* de Kaggle y subir los 3 CSV a `vuelos/landing/`.
7. Conectar este repositorio al workspace como Git folder.

## Cómo ejecutar

_En construcción: se completa cuando el Job esté definido._

Parámetros previstos del Job: `catalog`, `start_date`, `end_date`. Si no se completan, se usan los valores de `conf/settings.yaml`.

## Decisiones

- **Región Brazil South:** la suscripción Azure for Students no permite East US.
- **Un solo contenedor (`vuelos`)** con carpetas por uso, y una sola external location: más simple de gobernar que un contenedor por capa.
- **Sin eventos de archivo** en la external location: la ingesta es batch y se dispara desde el Job, así que no hace falta detectar archivos nuevos automáticamente.
- **Hash SHA-256** para la detección de duplicados y cambios: menor riesgo de colisión que MD5.
- **Setup parametrizado:** los nombres de Unity Catalog salen de `conf/settings.yaml` y no del código. Los permisos se dan a un grupo y no a usuarios individuales, así sumar o sacar a alguien no requiere cambiar el código.

## Fuentes y atribución

- *2015 Flight Delays and Cancellations*, Kaggle (licencia CC0).
- Zippenfenig, P. (2023). *Open-Meteo.com Weather API*. Datos de reanálisis ERA5 del Copernicus Climate Change Service.