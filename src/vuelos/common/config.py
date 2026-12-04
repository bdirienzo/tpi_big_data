"""
Lectura de la configuración del pipeline.

La configuración vive en conf/settings.yaml. Los parámetros del Job
(por ejemplo catalog, start_date, end_date) pisan los valores del archivo,
así el mismo código corre contra otro catálogo o rango de fechas sin cambios.
"""

from pathlib import Path

import yaml


# src/vuelos/common/config.py -> parents[3] es la raíz del repo
REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_SETTINGS_PATH = REPO_ROOT / "conf" / "settings.yaml"


def load_settings(path=DEFAULT_SETTINGS_PATH):
    """Lee el YAML de configuración y lo devuelve como diccionario."""
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def apply_overrides(settings, overrides):
    """
    Pisa valores de la configuración con los parámetros del Job.

    Solo se aceptan claves conocidas. Los valores vacíos se ignoran,
    así un parámetro sin completar no borra el valor del archivo.
    """
    result = dict(settings)
    result["period"] = dict(settings["period"])

    for key, value in overrides.items():
        if value is None or value == "":
            continue
        if key == "catalog":
            result["catalog"] = value
        elif key in ("start_date", "end_date"):
            result["period"][key] = value
        else:
            raise ValueError(f"Parámetro desconocido: {key}")

    return result


def get_job_params(dbutils, names):
    """
    Lee los parámetros del Job (widgets) que existan.
    Recibe dbutils como argumento para que este módulo se pueda probar sin Databricks.
    """
    params = {}
    for name in names:
        try:
            params[name] = dbutils.widgets.get(name)
        except Exception:
            params[name] = None
    return params


def table_name(settings, layer, table):
    """Nombre completo de una tabla: catalogo.esquema.tabla"""
    schema = settings["schemas"][layer]
    return f"{settings['catalog']}.{schema}.{table}"


def landing_path(settings, file_key):
    """Ruta del CSV de Kaggle dentro del volumen landing."""
    volume = settings["landing"]["volume"]
    file_name = settings["landing"]["files"][file_key]
    bronze = settings["schemas"]["bronze"]
    return f"/Volumes/{settings['catalog']}/{bronze}/{volume}/{file_name}"