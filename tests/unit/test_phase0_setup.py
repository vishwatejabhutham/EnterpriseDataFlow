"""Phase 0 verification tests: realigned repository layout, configuration, and ADR."""

from pathlib import Path

import yaml
from dotenv import dotenv_values

ROOT_DIR = Path(__file__).resolve().parents[2]


def test_required_directories_exist() -> None:
    expected_dirs = [
        "ingestion/shopify",
        "ingestion/stripe",
        "ingestion/ga4",
        "ingestion/batch",
        "ingestion/common",
        "webhooks/fastapi_app",
        "kafka/producers",
        "kafka/consumers",
        "kafka/schemas",
        "kafka/topics",
        "streaming/clickstream",
        "streaming/event_simulator",
        "spark/batch",
        "spark/streaming",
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
        ".github/workflows",
    ]
    missing = [d for d in expected_dirs if not (ROOT_DIR / d).is_dir()]
    assert not missing, f"Missing expected directories: {missing}"


def test_required_root_and_doc_files_exist() -> None:
    expected_files = [
        ".env.example",
        ".gitignore",
        "README.md",
        "docker-compose.yml",
        "requirements.txt",
        "pyproject.toml",
        "docs/setup/environment_setup.md",
        "docs/architecture/adr-001-source-architecture.md",
    ]
    missing = [f for f in expected_files if not (ROOT_DIR / f).is_file()]
    assert not missing, f"Missing expected files: {missing}"


def test_env_example_contains_new_source_and_kafka_keys() -> None:
    env_vars = dotenv_values(ROOT_DIR / ".env.example")
    required_keys = {
        "ENV",
        "SHOPIFY_STORE_DOMAIN",
        "SHOPIFY_CLIENT_ID",
        "SHOPIFY_CLIENT_SECRET",
        "SHOPIFY_ACCESS_TOKEN",
        "SHOPIFY_WEBHOOK_SECRET",
        "STRIPE_API_KEY",
        "STRIPE_WEBHOOK_SECRET",
        "GA4_PROPERTY_ID",
        "GA4_BIGQUERY_DATASET",
        "WEBHOOK_PORT",
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_SCHEMA_REGISTRY_URL",
        "KAFKA_TOPIC_ORDERS",
        "KAFKA_TOPIC_PAYMENTS",
        "KAFKA_TOPIC_PRODUCTS",
        "KAFKA_TOPIC_WEB_EVENTS",
        "KAFKA_TOPIC_CART_EVENTS",
        "KAFKA_TOPIC_DLQ",
        "SPARK_MASTER",
        "ADLS_CONTAINER_NAME",
    }
    missing = required_keys - set(env_vars.keys())
    assert not missing, f"Missing keys in .env.example: {missing}"


def test_docker_compose_is_valid_yaml_with_expected_services() -> None:
    compose_path = ROOT_DIR / "docker-compose.yml"
    data = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    services = data.get("services", {})
    expected_services = (
        "kafka",
        "schema-registry",
        "postgres-metadata",
        "prometheus",
        "grafana",
    )
    for svc in expected_services:
        assert svc in services, f"Missing service '{svc}' in docker-compose.yml"
    assert "debezium-connect" not in services


def test_gitignore_excludes_secrets_and_venv() -> None:
    gitignore = (ROOT_DIR / ".gitignore").read_text(encoding="utf-8")
    for entry in (".env", ".venv/", "dbt/profiles.yml"):
        assert entry in gitignore
