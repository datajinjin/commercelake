"""Static consistency checks between compose, connector, SQL, Trino and code (self-check)."""
import json
import re
from pathlib import Path

import yaml

from spark.common.settings import CATALOG, ORDERS_TOPIC, PAYMENTS_TOPIC
from spark.common.table_specs import TABLE_SPECS
from tools.register_connector import TEMPLATE, render

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
SCHEMA_SQL = (ROOT / "postgres/init/01_schema.sql").read_text()
ENV_EXAMPLE = dict(line.split("=", 1) for line in (ROOT / ".env.example").read_text().splitlines()
                   if line and not line.startswith("#"))


def test_connector_template_renders_and_uses_pk_keys():
    cfg = render(TEMPLATE.read_text(), {k: v or "x" for k, v in ENV_EXAMPLE.items()} | {"KAFKA_TOPIC_PARTITIONS": "6"})
    assert cfg["plugin.name"] == "pgoutput"
    assert "message.key.columns" not in cfg  # key = primary key (verified live by verify_partitioning.py)
    assert cfg["decimal.handling.mode"] == "string"
    assert cfg["publication.name"] in SCHEMA_SQL
    tables = {t.split(".")[1] for t in cfg["table.include.list"].split(",")}
    assert tables == set(TABLE_SPECS)
    assert f"{cfg['topic.prefix']}.public.orders" == ORDERS_TOPIC
    assert f"{cfg['topic.prefix']}.public.payments" == PAYMENTS_TOPIC


def test_connector_template_has_no_literal_secrets():
    raw = json.loads(TEMPLATE.read_text())
    assert raw["database.password"] == "${DEBEZIUM_DB_PASSWORD}"


def test_render_fails_on_missing_env():
    import pytest

    with pytest.raises(KeyError):
        render(TEMPLATE.read_text(), {})


def test_all_cdc_tables_have_full_replica_identity_and_are_published():
    for t in TABLE_SPECS:
        assert f"CREATE TABLE {t} (" in SCHEMA_SQL
        assert re.search(rf"ALTER TABLE {t}\s+REPLICA IDENTITY FULL", SCHEMA_SQL)
    pub = re.search(r"CREATE PUBLICATION \w+ FOR TABLE ([^;]+);", SCHEMA_SQL).group(1)
    assert {x.strip() for x in pub.split(",")} == set(TABLE_SPECS)


def test_declared_specs_match_schema_sql():
    for name, spec in TABLE_SPECS.items():
        body = SCHEMA_SQL.split(f"CREATE TABLE {name} (")[1].split(");")[0]
        sql_cols = [ln.strip().split()[0] for ln in body.splitlines() if ln.strip()]
        assert sql_cols == spec.column_names, name


def test_compose_dependencies_exist():
    services = COMPOSE["services"]
    for name, svc in services.items():
        deps = svc.get("depends_on", [])
        for d in (deps if isinstance(deps, list) else deps.keys()):
            assert d in services, f"{name} depends on unknown service {d}"


def test_airflow_targets_the_spark_container():
    from importlib import util

    spec = util.spec_from_file_location("dag_common", ROOT / "airflow/dags/_common.py")
    mod = util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert COMPOSE["services"]["spark"]["container_name"] == mod.SPARK_CONTAINER
    assert COMPOSE["services"]["airflow"]["environment"]["SPARK_CONTAINER"] == mod.SPARK_CONTAINER


def test_compose_variables_are_documented_in_env_example():
    text = (ROOT / "docker-compose.yml").read_text()
    used = set(re.findall(r"\$\{([A-Z0-9_]+)(?::-[^}]*)?\}", text))
    assert used <= set(ENV_EXAMPLE), used - set(ENV_EXAMPLE)


def test_trino_catalog_matches_spark_catalog():
    props = dict(line.split("=", 1) for line in (ROOT / "infra/trino/catalog/lakehouse.properties").read_text().splitlines()
                 if "=" in line)
    assert props["iceberg.jdbc-catalog.catalog-name"] == CATALOG
    assert "catalog-db:5432/iceberg_catalog" in props["iceberg.jdbc-catalog.connection-url"]
    assert COMPOSE["services"]["catalog-db"]["environment"]["POSTGRES_DB"] == "iceberg_catalog"
    assert not any(v.strip() and "ENV:" not in v and "secret" in k for k, v in props.items())


def test_env_example_has_no_real_looking_secrets():
    for k, v in ENV_EXAMPLE.items():
        if any(s in k for s in ("PASSWORD", "KEY")) and k != "AWS_REGION":
            assert v.startswith("change-me"), k
