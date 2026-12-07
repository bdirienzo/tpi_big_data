-- =========================================================
-- Setup de Unity Catalog para el TPI Vuelos
-- Recursos de Azure (creados en el portal, RG rg-tpi-vuelos, Brazil South):
--   Storage ADLS Gen2: sttpivuelos (contenedor: vuelos)
--   Access Connector:  adac-tpi-vuelos (rol Storage Blob Data Contributor sobre sttpivuelos)
--   Workspace:         dbw-tpi-vuelos
-- La storage credential cred_tpi_vuelos se crea desde la UI de Catalog
-- (Datos externos > Credenciales) usando el Access Connector.
-- Este script es idempotente: se puede correr varias veces sin duplicar nada.
-- =========================================================

-- 1. Ubicación externa sobre el contenedor
CREATE EXTERNAL LOCATION IF NOT EXISTS ext_tpi_vuelos
  URL 'abfss://vuelos@sttpivuelos.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL cred_tpi_vuelos)
  COMMENT 'Contenedor vuelos del TPI';

-- 2. Catálogo del entorno de desarrollo
CREATE CATALOG IF NOT EXISTS tpi_vuelos_dev
  MANAGED LOCATION 'abfss://vuelos@sttpivuelos.dfs.core.windows.net/catalog'
  COMMENT 'TPI Vuelos - entorno dev';

-- 3. Un esquema por capa
CREATE SCHEMA IF NOT EXISTS tpi_vuelos_dev.bronze COMMENT 'Datos crudos tal cual llegan + metadatos de carga';
CREATE SCHEMA IF NOT EXISTS tpi_vuelos_dev.silver COMMENT 'Datos validados y conformados';
CREATE SCHEMA IF NOT EXISTS tpi_vuelos_dev.gold   COMMENT 'Modelo estrella y tabla de ML';

-- 4. Volumen para leer los CSV de Kaggle subidos a vuelos/landing
CREATE EXTERNAL VOLUME IF NOT EXISTS tpi_vuelos_dev.bronze.landing
  LOCATION 'abfss://vuelos@sttpivuelos.dfs.core.windows.net/landing'
  COMMENT 'CSV de Kaggle (flights, airlines, airports) subidos a mano';

-- 5. Permisos para el equipo
GRANT ALL PRIVILEGES ON EXTERNAL LOCATION ext_tpi_vuelos TO `psevilla@mail.austral.edu.ar`;
GRANT ALL PRIVILEGES ON EXTERNAL LOCATION ext_tpi_vuelos TO `bdirienzo@mail.austral.edu.ar`;
GRANT ALL PRIVILEGES ON EXTERNAL LOCATION ext_tpi_vuelos TO `salmironnanni@mail.austral.edu.ar`;

GRANT ALL PRIVILEGES ON CATALOG tpi_vuelos_dev TO `psevilla@mail.austral.edu.ar`;
GRANT ALL PRIVILEGES ON CATALOG tpi_vuelos_dev TO `bdirienzo@mail.austral.edu.ar`;
GRANT ALL PRIVILEGES ON CATALOG tpi_vuelos_dev TO `salmironnanni@mail.austral.edu.ar`;

-- Permiso sobre la credencial (así el setup lo puede correr cualquiera del equipo)
GRANT ALL PRIVILEGES ON STORAGE CREDENTIAL cred_tpi_vuelos TO `psevilla@mail.austral.edu.ar`;
GRANT ALL PRIVILEGES ON STORAGE CREDENTIAL cred_tpi_vuelos TO `bdirienzo@mail.austral.edu.ar`;
GRANT ALL PRIVILEGES ON STORAGE CREDENTIAL cred_tpi_vuelos TO `salmironnanni@mail.austral.edu.ar`;

-- Permisos al service principal con el que corre el Job (sp-tpi-vuelos-job)
GRANT ALL PRIVILEGES ON CATALOG tpi_vuelos_dev TO `2faa3f7d-4460-4f38-9a2f-0dbbfa5c6394`;

-- 6. Lectura de gold para la cátedra (completar cuando la cátedra pase el usuario/grupo)
-- GRANT USE CATALOG ON CATALOG tpi_vuelos_dev TO `catedra`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA tpi_vuelos_dev.gold TO `catedra`;