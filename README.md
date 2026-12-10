# TPI Vuelos Domésticos - Procesamiento de Big Data

Pipeline Medallion en Azure Databricks que integra los vuelos domésticos de EE.UU. de 2015 (Kaggle) con clima horario (Open-Meteo) y feriados (Nager.Date), y publica dos productos Gold: un modelo estrella para analítica de puntualidad y una tabla de entrenamiento para predecir retrasos de 15 minutos o más.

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
- Volumen: `tpi_vuelos_dev.bronze.landing` → CSV de Kaggle y del BTS
- Grupo `tpi-vuelos-equipo` (los 4 integrantes): todos los permisos sobre credencial, ubicación externa y catálogo
- Service principal `sp-tpi-vuelos-job`: identidad con la que corre el Job
- Cátedra: lectura sobre `gold` (`USE CATALOG`, `USE SCHEMA`, `SELECT`)

## Estructura del repositorio

```
conf/settings.yaml        Configuración (catálogo, fechas, aeropuertos, variables de clima, umbrales)
src/vuelos/common/        Lógica compartida: configuración, auditoría, errores, códigos de aeropuertos y llamadas a APIs
src/vuelos/bronze/        Ingesta
src/vuelos/silver/        Limpieza, conformado y controles de calidad
src/vuelos/gold/          Modelo estrella y tabla de ML
notebooks/                Puntos de entrada delgados que ejecuta el Job (una carpeta por capa)
scripts/query_gold.py     Consulta externa a Gold con el SQL Warehouse (se corre desde una compu)
sql/                      Consultas analíticas sobre Gold
resources/job_vuelos.yml  Definición del Job exportada desde Databricks (YAML)
tests/                    Pruebas de la lógica de transformación
docs/                     Diagramas: DAG del Job y modelo estrella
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
9. Dar a la cátedra permiso de lectura sobre `gold`: `USE CATALOG` sobre `tpi_vuelos_dev`, y `USE SCHEMA` y `SELECT` sobre `tpi_vuelos_dev.gold`.

## Cómo ejecutar

El pipeline completo corre con el Job `job_tpi_vuelos` (definición en `resources/job_vuelos.yml`). Toma el código directo de la rama `main` de este repositorio y usa cómputo serverless.

**Parámetros del Job**

| Parámetro | Valor por defecto | Uso |
|---|---|---|
| `catalog` | `tpi_vuelos_dev` | Catálogo de Unity Catalog donde se escriben las tablas |
| `start_date` | `2015-01-01` | Inicio del período a procesar |
| `end_date` | `2015-12-31` | Fin del período a procesar |
| `batch_id` | `{{job.run_id}}` | Lote de la corrida. Un repair run conserva el mismo `run_id`, así que las tareas reparadas escriben en el mismo lote |
| `force_fail` | `false` | Si vale `true`, la tarea `g3a_gold_dimensions` falla a propósito, para probar el repair run |

El resto de la configuración (URLs de las APIs, cantidad de aeropuertos, variables de clima, umbrales y cortes) está en `conf/settings.yaml`. Los parámetros del Job pisan los valores del archivo.

**Orden de las tareas**

Hay un carril por fuente (vuelos, clima y feriados): arrancan en paralelo y se juntan en los controles de calidad antes de Gold.

- Bronze: las tres ingestas (`b1a_bronze_csv`, `b1b_bronze_weather` y `b1c_bronze_holidays`) en paralelo.
- Silver: `s2b` después de `b1a`, `s2a` (vuelos) después de `s2b` (necesita la zona horaria de cada aeropuerto), `s2c` después de `b1b`, `s2d` después de `b1c`. `s2e_silver_quality` espera a los tres carriles (vuelos, clima y feriados), corre los controles de calidad y frena el pipeline si falla un control crítico.
- Gold A: `g3a_gold_dimensions` → `g3b_gold_fact_flights` → `g3c_gold_star_schema_queries`, después de `s2e`.
- Gold B: `g3d_gold_ml_training`, después de `s2e` y en paralelo con Gold A.

**Ejecución**

- Manual: en Databricks, Trabajos y canalizaciones → `job_tpi_vuelos` → Ejecutar ahora (o Ejecutar ahora con parámetros distintos).
- Programada: trigger diario a las 03:00 (America/Cordoba), pausado en desarrollo para no generar costos.
- Corre como el service principal `sp-tpi-vuelos-job`, no como un usuario.
- La duración de cada corrida se ve en el historial del Job, y el costo se mide con la tabla `system.billing.usage`, filtrando por el `run_id`.

**Reintentos y fallos**

- Las tareas que llaman a APIs externas (clima y feriados) tienen 3 reintentos; el resto 1; la de calidad 0, porque un fallo de calidad no se arregla reintentando.
- Cada tarea tiene timeout (10 a 30 minutos) y hay una alerta si `s2a_silver_flights` supera los 20 minutos.
- Si falla una tarea, se avisa por mail a los 4 integrantes. Una vez corregido el problema, se usa **Reparar ejecución** para volver a correr solo la tarea fallida y las que dependen de ella, sin repetir lo que ya salió bien.
- Para probar el repair run sin tocar el código: correr el Job con `force_fail = true` (falla `g3a_gold_dimensions`) y después **Reparar ejecución** cambiando el parámetro a `false`.

## Consulta externa a Gold

`scripts/query_gold.py` consulta las tablas Gold desde afuera de Databricks, a través del SQL Warehouse. La conexión se lee de variables de entorno; el token nunca va en el código ni en el repositorio.

```bash
pip install databricks-sql-connector
export DATABRICKS_SERVER_HOSTNAME=<host del workspace>
export DATABRICKS_HTTP_PATH=<HTTP path del SQL Warehouse>
export DATABRICKS_TOKEN=<token personal>
export TPI_CATALOG=tpi_vuelos_dev        # opcional
python scripts/query_gold.py
```

## Tests

Prueban la lógica de transformación con datos chicos, sin ejecutar el pipeline: crean una sesión de Spark local (`tests/conftest.py`) y simulan las respuestas de las APIs. Requieren Java 17 y `pyspark`, que no está en `requirements.txt` porque el Job no lo usa (Databricks ya trae Spark).

```bash
pip install -r requirements.txt pyspark
pytest
```

## Decisiones

### Infraestructura
- **Región Brazil South:** la suscripción Azure for Students no permite East US.
- **Un solo contenedor (`vuelos`)** con carpetas por uso, y una sola external location: más simple de gobernar que un contenedor por capa.
- **Sin eventos de archivo** en la external location: la ingesta es batch y se dispara desde el Job, así que no hace falta detectar archivos nuevos automáticamente.
- **Unity Catalog configurado a mano:** la external location, el catálogo, los esquemas, el volumen y los permisos se crearon una vez desde la interfaz. Los permisos se dan a un grupo y no a usuarios individuales, así sumar o sacar a alguien no requiere cambiar nada.
- **Acceso de la cátedra:** permiso de solo lectura sobre `gold`, otorgado a mano, y consulta externa con un token personal a través del SQL Warehouse.

### Bronze
- **Copia fiel:** los CSV se guardan con todas las columnas como texto y con sus nombres originales; los tipos se definen en Silver.
- **CSV: full load con overwrite.** El dataset es histórico y estático, así que reemplazar la tabla es simple e idempotente. Se lee en modo `FAILFAST`: si una fila viene mal formada, falla el archivo entero y queda registrado (preferimos frenar a cargar un archivo parcial).
- **Trazabilidad:** cada fila lleva `_source`, `_ingested_at`, `_batch_id` (el `run_id` del Job) y, en los CSV, `_source_file`.
- **Registro de errores** en `bronze.ingest_errors`, una sola tabla para todas las fuentes. Se escribe con `replaceWhere` por fuente y lote: re-ejecutar el mismo lote no duplica los errores.
- **Clima solo para los 50 aeropuertos de origen con más vuelos**, contados después de traducir los códigos de octubre. Se calculan leyendo los CSV de `landing` (vuelos, aeropuertos y códigos del BTS), así la ingesta del clima no espera a la de los CSV. Una llamada por aeropuerto, para aislar fallos.
- **Costo de la API:** se calcula antes de llamar con la fórmula de la consigna (~782 de 10.000 llamadas diarias). Pausa de 2 s entre llamadas para no superar el límite por minuto.
- **Reintentos** con espera exponencial (1, 2, 4... segundos, con tope) ante HTTP 429, errores 5xx y timeouts; los errores definitivos (otros 4xx) no se reintentan.
- **Clima con MERGE** por aeropuerto y rango de fechas: re-ejecutar no duplica. Si falla algún aeropuerto, se registra el error y la tarea falla; el repair run vuelve a pedir los 50.
- **Feriados con overwrite:** una llamada por año; si falla, no se pisa la tabla anterior.

### Silver
- **Códigos de aeropuerto de octubre 2015:** vienen como IDs numéricos del BTS. Se traducen a IATA con la tabla Master Coordinate del BTS (código vigente en el período), con un broadcast join. Si queda algún código sin traducir o ambiguo, la tarea falla. Se conservan los códigos originales en `origin_airport_raw` y `dest_airport_raw`.
- **Zona horaria de cada aeropuerto** a partir de sus coordenadas (`timezonefinder`). Los tres aeropuertos sin coordenadas (ECP, PBG, UST) tienen la zona cargada en `settings.yaml`.
- **Horarios en UTC:** la salida programada se convierte de hora local a UTC con la zona del aeropuerto de origen (respeta el horario de verano). La llegada programada se calcula como salida UTC + duración programada, porque `SCHEDULED_ARRIVAL` está en hora local del destino y sin fecha.
- **Clima en UTC:** Open-Meteo devuelve las horas con un desfase fijo todo el año; se resta `utc_offset_seconds`. Las horas que se repiten al atrasar el reloj se conservan, diferenciadas por su hora UTC.
- **`flight_id`:** hash SHA-256 de fecha, aerolínea, número de vuelo, origen, destino y salida programada, para tener un identificador único y eliminar duplicados. Se incluye el destino porque un mismo número de vuelo puede ir a dos destinos el mismo día. SHA-256 tiene menos riesgo de colisión que MD5.
- **Carga:** overwrite completo desde Bronze, filtrado por el período del Job.
- **Controles de calidad** (17, en `silver.dq_results`) sobre vuelos, aerolíneas, aeropuertos, clima y feriados: críticos (frenan el pipeline) e informativos (solo se registran). Corren en una tarea propia después de construir todo Silver, porque varios cruzan tablas; Gold depende solo de esa tarea, así que un control crítico fallido impide que los datos lleguen a Gold. Se escriben con `replaceWhere` por lote.

### Gold A: modelo estrella
- **Grano de `fact_flights`:** un vuelo programado, incluidos los cancelados y los desviados.
- **Medidas:** demoras de salida y llegada, causas de demora, duración y distancia; indicadores de demora ≥ 15 min, cancelado y desviado. Los indicadores de demora quedan vacíos cuando no aplican (sin salida en los cancelados; sin llegada en cancelados y desviados).
- **Claves:** `date_key` entero `AAAAMMDD`; código IATA (clave natural) para aerolíneas y aeropuertos; `weather_key` sustituta para cada combinación de categorías de clima.
- **`dim_airport` cumple dos roles:** origen y destino.
- **Clima:** cada vuelo toma el clima de su aeropuerto de origen en la hora UTC de la salida programada (la precipitación de esa fila es la de la hora anterior, ya conocida al salir). Se categoriza precipitación (`No rain` / `Light` / `Moderate` / `Heavy`, cortes en 0, 1 y 4 mm) y viento (`Calm` / `Moderate` / `Strong`, cortes en 20 y 40 km/h). Los cortes están en `settings.yaml`.
- **Vuelos sin clima** (orígenes fuera del top 50): apuntan a la fila `-1` ("Unknown") de `dim_weather`, para que un join común no los descarte. Lo mismo con un aeropuerto o aerolínea desconocidos (`UNK`).
- **Integridad referencial:** la tarea falla si algún vuelo no se puede unir con alguna dimensión, o si la cantidad de vuelos difiere de Silver.
- **Documentación:** comentarios de Unity Catalog en todas las tablas y columnas.
- **Consultas:** la 2 toma los 10 orígenes con más vuelos y excluye los cancelados; la 3 considera rutas con al menos 1.000 vuelos programados y promedia la demora sobre los vuelos completados.

### Gold B: tabla de machine learning
- **Población:** vuelos completados (ni cancelados ni desviados) con clima en el origen, como define la consigna. Cada exclusión queda contada, con su motivo, en `gold.ml_exclusions`.
- **Variable objetivo:** `target` = llegada con 15 minutos o más de demora.
- **Predictoras:** calendario (mes, día de la semana, fin de semana, feriado), ruta y programación (aerolínea, origen, destino, hora de salida, hora de llegada programada, duración, distancia), clima en el origen a la hora de salida e historial previo. No se usa ninguna columna de operación real, estado final ni causas de demora.
- **Historial sin fuga de información:** cantidad de vuelos y tasa de demora por aerolínea y por aeropuerto de origen en una ventana de 30 días que termina 2 días antes del vuelo (ni el mismo día ni el anterior). Cada vuelo del historial se ubica por su hora real de llegada, así solo cuenta si ya había terminado.
- **Nulos:** si no hay historia en la ventana (por ejemplo, los primeros días de enero), la cantidad queda en 0 y la tasa vacía, para distinguir "sin historia" de "historia sin demoras".
- **Desbalance de clases:** no se balancea la tabla, para no alterar la distribución real. La cantidad de vuelos demorados y puntuales de cada partición queda en el resumen de la tarea `g3d_gold_ml_training`. El tratamiento (pesos de clase, submuestreo) queda para la etapa de modelado.
- **Partición temporal** por la fecha UTC de la salida programada: entrenamiento hasta el 31/08, validación hasta el 31/10 y prueba el resto. Los cortes están en `settings.yaml`.
- **Supuesto de pronóstico perfecto:** como define la consigna, se usa el clima observado (reanálisis) a la hora de salida como si fuera un pronóstico perfecto. En producción habría que usar el pronóstico disponible al momento de predecir.
- **Diccionario de datos** en `gold.ml_dictionary` (nombre, tipo, descripción, origen y momento de disponibilidad) y como comentarios de columna en Unity Catalog.
- **Sin modelo entrenado:** entrenar un modelo era opcional; nos enfocamos en que la tabla no tenga fuga de información.

### Orquestación (Job de Lakeflow)
- **12 tareas de tipo notebook**, una por paso, con el código tomado de la rama `main` del repositorio.
- **Dependencias por disponibilidad de datos** y paralelismo donde se puede: las tres ingestas de Bronze en paralelo, una por fuente; vuelos de Silver después de aeropuertos (necesita la zona horaria); los tres carriles se juntan en los controles de calidad, y Gold A y Gold B corren en paralelo después de ellos. Descartamos hacer los controles dentro de cada tarea, como alternativa, porque los que cruzan tablas quedaban repartidos y no había un único punto de corte antes de Gold.
- **Cómputo serverless en modo estándar:** se paga solo mientras corre cada tarea y no hay clusters que administrar. El modo estándar es más barato, a cambio de unos minutos de arranque por tarea; por eso la corrida tarda bastante más que el procesamiento real.
- **Parámetros del Job** (y no de cada tarea): catálogo, fechas y lote tienen que ser iguales en todas las tareas.
- **Reintentos:** 3 en las tareas que llaman a APIs, 1 en el resto, 0 en la de calidad (un control fallido no se arregla reintentando). Timeouts de 10 a 30 minutos por tarea y alerta si `s2a_silver_flights` supera los 20 minutos.
- **Notificaciones** por mail a los cuatro integrantes si falla una corrida.
- **Re-ejecución segura:** overwrite, MERGE y `replaceWhere` no duplican datos; el Job tiene cola, así que no corren dos ejecuciones a la vez.
- **Repair run** demostrado con un fallo provocado (parámetro `force_fail = true` en `g3a_gold_dimensions`).
- **Tags** `proyecto = tpi-vuelos` y `entorno = dev` para identificar el costo en las tablas de facturación de Databricks.
- **Trigger:** programado diario a las 03:00, en pausa, porque los datos de 2015 no cambian. En producción correría todos los días, de madrugada, porque el historial de Gold B necesita los vuelos del día anterior.
- **Identidad:** corre como el service principal `sp-tpi-vuelos-job`, sin depender de la cuenta de ningún integrante.

## Fuentes y atribución

- *2015 Flight Delays and Cancellations*, Kaggle (licencia CC0).
- Bureau of Transportation Statistics (BTS), U.S. Department of Transportation: tabla de códigos de aeropuertos (`master_coordinate.csv`), usada para traducir los códigos numéricos de aeropuerto de octubre de 2015.
- Zippenfenig, P. (2023). *Open-Meteo.com Weather API*. Datos de reanálisis ERA5 del Copernicus Climate Change Service.
- Nager.Date, API pública de feriados (date.nager.at): feriados federales de EE.UU. de 2015.
- Biblioteca `timezonefinder`, para obtener la zona horaria de cada aeropuerto a partir de sus coordenadas.

## Integrantes

- Victoria Marull
- Paz Sevilla
- Santino Almiron Nanni
- Bernardo Di Rienzo
