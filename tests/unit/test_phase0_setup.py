"""Phase 0 verification tests: repository layout, configuration, and tooling."""

from pathlib import Path

import yaml
from dotenv import dotenv_values

ROOT_DIR = Path(__file__).resolve().parents[2]


def test_required_directories_exist() -> None:
    expected_dirs = [
        "ingestion/api",
        "ingestion/batch",
        "ingestion/database",
        "kafka/producers",
        "kafka/consumers",
        "kafka/topics",
        "kafka/schemas",
        "cdc/debezium",
        "cdc/processing",
        "spark/batch",
        "spark/streaming",
        "spark/transformations",
        "spark/common",
        "databricks/notebooks",
        "databricks/jobs",
        "databricks/resources",
        "dbt/models/staging",
        "dbt/models/intermediate",
        "dbt/models/marts",
        "dbt/snapshots",
        "dbt/tests",
        "dbt/macros",
        "airflow/dags",
        "contracts",
        "quality",
        "monitoring",
        "dashboards",
        "infrastructure/azure",
        "infrastructure/docker",
        "tests/unit",
        "tests/integration",
        "tests/recovery",
        "tests/performance",
        "docs/architecture",
        "docs/setup",
        "docs/data_dictionary",
        "docs/operations",
        "docs/benchmarks",
        ".github/workflows",
    ]
    missing = [d for d in expected_dirs if not (ROOT_DIR / d).is_dir()]
    assert not missing, f"Missing expected directories: {missing}"


def test_required_root_files_exist() -> None:
    expected_files = [
        ".env.example",
        ".gitignore",
        "README.md",
        "docker-compose.yml",
        "requirements.txt",
        "pyproject.toml",
        "docs/setup/environment_setup.md",
    ]
    missing = [f for f in expected_files if not (ROOT_DIR / f).is_file()]
    assert not missing, f"Missing expected files: {missing}"


def test_env_example_contains_core_keys() -> None:
    env_vars = dotenv_values(ROOT_DIR / ".env.example")
    required_keys = {
        "ENV",
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_SCHEMA_REGISTRY_URL",
        "DEBEZIUM_CONNECT_URL",
        "SPARK_MASTER",
        "ADLS_CONTAINER_NAME",
    }
    missing = required_keys - set(env_vars.keys())
    assert not missing, f"Missing keys in .env.example: {missing}"


def test_docker_compose_is_valid_yaml_with_core_services() -> None:
    compose_path = ROOT_DIR / "docker-compose.yml"
    data = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    services = data.get("services", {})
    expected_services = (
        "postgres",
        "kafka",
        "schema-registry",
        "debezium-connect",
        "prometheus",
        "grafana",
    )
    for svc in expected_services:
        assert svc in services, f"Missing service '{svc}' in docker-compose.yml"

    pg_cmd = " ".join(services["postgres"].get("command", []))
    assert "wal_level=logical" in pg_cmd


def test_gitignore_excludes_secrets_and_venv() -> None:
    gitignore = (ROOT_DIR / ".gitignore").read_text(encoding="utf-8")
    for entry in (".env", ".venv/", "dbt/profiles.yml"):
        assert entry in gitignore
