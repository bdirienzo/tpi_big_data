# TPI Vuelos Domésticos - Procesamiento de Big Data

Pipeline Medallion en Azure Databricks que integra los vuelos domésticos de EE.UU. de 2015 (Kaggle) con clima horario (Open-Meteo) y publica dos productos Gold: un modelo estrella para analítica de puntualidad y una tabla de entrenamiento para predecir retrasos de 15 minutos o más.

## Arquitectura

```
Fuentes                Bronze                  Silver                     Gold
-------                ------                  ------                     ----
Kaggle CSV  ──┐        tal cual llegan +       validados, tipados,        fact_flights + dimensiones
(flights,     ├──────► metadatos de carga ───► claves y granularidad ───► ml_flight_delay_training
airlines,     │        (_source, _ingested_at, conformadas
airports)     │        _batch_id) + rechazos
BTS CSV ──────┤
Open-Meteo ───┤
(API REST)    │
Nager.Date ───┘
(API REST)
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
conf/settings.yaml        Configuración (catálogo, fechas, aeropuertos, variables de clima)
src/vuelos/common/        Lógica compartida: configuración, auditoría, errores, códigos de aeropuertos y llamadas a APIs
src/vuelos/bronze/        Ingesta
src/vuelos/silver/        Limpieza y conformado
src/vuelos/gold/          Modelo estrella y tabla de ML
notebooks/                Puntos de entrada delgados que ejecuta el Job (una carpeta por capa)
scripts/query_gold.py     Consulta externa a Gold con el SQL Warehouse (se corre desde una compu)
sql/                      Consultas analíticas sobre Gold
resources/job_vuelos.yml  Definición del Job exportada desde Databricks (YAML)
tests/                    Pruebas de la lógica de transformación
```

## Cómo desplegar

1. Crear en Azure, en el mismo Resource Group y región: el Storage Account con espacio de nombres jerárquico, el contenedor `vuelos`, el Access Connector y el workspace de Databricks (Premium).
2. Asignar al Access Connector el rol **Storage Blob Data Contributor** sobre el Storage Account.
3. En Databricks, crear la storage credential `cred_tpi_vuelos` con el ID del Access Connector (Catálogo → Datos externos → Credenciales).
4. Crear el grupo `tpi-vuelos-equipo` (Configuración → Identidad y acceso → Grupos) y agregar a los integrantes.
5. Desde la interfaz de Databricks, crear la external location `ext_tpi_vuelos` (apuntando a `abfss://vuelos@sttpivuelos.dfs.core.windows.net/`), el catálogo `tpi_vuelos_dev` con managed location en la carpeta `catalog/`, los esquemas `bronze`, `silver` y `gold`, y el volumen externo `bronze.landing` (carpeta `landing/`). Dar permisos al grupo `tpi-vuelos-equipo` y al service principal `sp-tpi-vuelos-job`.
6. Descargar el dataset *2015 Flight Delays and Cancellations* de Kaggle y subir los 3 CSV a `vuelos/landing/`, junto con `master_coordinate.csv` (códigos de aeropuertos del BTS).
7. Conectar este repositorio al workspace como Git folder.
8. Crear el Job a partir de `resources/job_vuelos.yml` y asignarle como run-as el service principal `sp-tpi-vuelos-job`.

## Cómo ejecutar

El pipeline completo corre con el Job `job_tpi_vuelos` (definición en `resources/job_vuelos.yml`). Toma el código directo de la rama `main` de este repositorio y usa cómputo serverless.

**Parámetros del Job**

| Parámetro | Valor por defecto | Uso |
|---|---|---|
| `catalog` | `tpi_vuelos_dev` | Catálogo de Unity Catalog donde se escriben las tablas |
| `start_date` | `2015-01-01` | Inicio del período a procesar |
| `end_date` | `2015-12-31` | Fin del período a procesar |
| `force_fail` | `false` | Si vale `true`, la tarea `g3a_gold_dimensions` falla a propósito, para probar el repair run |

**Orden de las tareas**

- Bronze: `b1a_bronze_csv` y `b1c_bronze_holidays` en paralelo; `b1b_bronze_weather` después de `b1a`.
- Silver: `s2b` y `s2a` (vuelos) después de `b1a`, `s2c` después de `b1b`, `s2d` después de `b1c`. `s2e_silver_quality` corre los controles de calidad y frena el pipeline si falla un control crítico.
- Gold A: `g3a_gold_dimensions` → `g3b_gold_fact_flights` → `g3c_gold_star_schema_queries`.
- Gold B: `g3d_gold_ml_training`, en paralelo con Gold A.

**Ejecución**

- Manual: en Databricks, Trabajos y canalizaciones → `job_tpi_vuelos` → Ejecutar ahora (o Ejecutar ahora con parámetros distintos).
- Programada: trigger diario a las 03:00 (America/Cordoba), pausado en desarrollo para no generar costos.
- Corre como el service principal `sp-tpi-vuelos-job`, no como un usuario.
- Una corrida completa tarda unos 23 minutos.

**Reintentos y fallos**

- Las tareas que llaman a APIs externas (clima y feriados) tienen 3 reintentos; el resto 1; la de calidad 0, porque un fallo de calidad no se arregla reintentando.
- Cada tarea tiene timeout (10 a 30 minutos).
- Si falla una tarea, se avisa por mail a los 4 integrantes. Una vez corregido el problema, se usa **Reparar ejecución** para volver a correr solo la tarea fallida y las que dependen de ella, sin repetir lo que ya salió bien.
- Para probar el repair run sin tocar el código: correr el Job con `force_fail = true` (falla `g3a_gold_dimensions`) y después **Reparar ejecución** cambiando el parámetro a `false`.

## Decisiones

- **Región Brazil South:** la suscripción Azure for Students no permite East US.
- **Un solo contenedor (`vuelos`)** con carpetas por uso, y una sola external location: más simple de gobernar que un contenedor por capa.
- **Sin eventos de archivo** en la external location: la ingesta es batch y se dispara desde el Job, así que no hace falta detectar archivos nuevos automáticamente.
- **Hash SHA-256** para la detección de duplicados y cambios: menor riesgo de colisión que MD5.
- **Unity Catalog configurado a mano:** la external location, el catálogo, los esquemas, el volumen y los permisos se crearon una vez desde la interfaz. Los permisos se dan a un grupo y no a usuarios individuales, así sumar o sacar a alguien no requiere cambiar nada.

## Fuentes y atribución

- *2015 Flight Delays and Cancellations*, Kaggle (licencia CC0).
- Bureau of Transportation Statistics (BTS), U.S. Department of Transportation: tabla de códigos de aeropuertos (`master_coordinate.csv`), usada para traducir los códigos numéricos de aeropuerto de octubre de 2015.
- Zippenfenig, P. (2023). *Open-Meteo.com Weather API*. Datos de reanálisis ERA5 del Copernicus Climate Change Service.
- Nager.Date, API pública de feriados (date.nager.at): feriados federales de EE.UU. de 2015.