from vuelos.common.config import apply_overrides, load_settings
from vuelos.common.unity_catalog import build_setup_statements, storage_url


def test_storage_url():
    uc = {"container": "vuelos", "storage_account": "cuenta"}

    assert storage_url(uc) == "abfss://vuelos@cuenta.dfs.core.windows.net/"
    assert storage_url(uc, "landing") == "abfss://vuelos@cuenta.dfs.core.windows.net/landing"


def test_setup_usa_el_catalogo_del_parametro():
    settings = apply_overrides(load_settings(), {"catalog": "vuelos_test"})

    statements = build_setup_statements(settings)

    catalog_statements = [s for s in statements if "CREATE CATALOG" in s]
    assert len(catalog_statements) == 1
    assert "`vuelos_test`" in catalog_statements[0]
    assert "catalog/vuelos_test" in catalog_statements[0]


def test_setup_crea_un_esquema_por_capa():
    statements = build_setup_statements(load_settings())

    schemas = [s for s in statements if "CREATE SCHEMA" in s]
    assert len(schemas) == 3


def test_setup_da_permisos_a_cada_principal_del_equipo():
    settings = load_settings()
    settings["unity_catalog"] = dict(settings["unity_catalog"])
    settings["unity_catalog"]["team_principals"] = ["grupo_a", "grupo_b"]

    statements = build_setup_statements(settings)

    grants_a = [s for s in statements if "GRANT" in s and "`grupo_a`" in s]
    grants_b = [s for s in statements if "GRANT" in s and "`grupo_b`" in s]
    assert len(grants_a) == 3
    assert len(grants_b) == 3


def test_setup_sin_lectores_no_da_permisos_de_lectura():
    settings = load_settings()
    settings["unity_catalog"] = dict(settings["unity_catalog"])
    settings["unity_catalog"]["reader_principals"] = []

    statements = build_setup_statements(settings)

    assert not any("SELECT" in s for s in statements)


def test_setup_es_idempotente():
    statements = build_setup_statements(load_settings())

    creates = [s for s in statements if s.startswith("CREATE")]
    assert all("IF NOT EXISTS" in s for s in creates)