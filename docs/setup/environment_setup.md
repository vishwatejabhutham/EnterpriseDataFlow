# Phase 0 — Environment Setup & Compatibility Guide

## 1. Compatibility Matrix

| Component | Target Version | Notes |
|---|---|---|
| Python | 3.12.x | Verified with `.venv` on macOS Apple Silicon |
| Java (for Spark) | OpenJDK 17 | Required for Apache Spark 3.5.x |
| Apache Spark | 3.5.x + Delta Lake 3.2.x | Phase 6+ |
| PostgreSQL | 16 (Docker `postgres:16-alpine`) | Configured with `wal_level=logical` for Phase 5 CDC |
| Apache Kafka | 3.7.1 (KRaft mode) | Single-node broker without ZooKeeper |
| Confluent Schema Registry | 7.7.1 | Avro / JSON Schema validation |
| Debezium Connect | 2.7 | PostgreSQL logical replication connector |
| Prometheus / Grafana | 2.55.1 / 11.3.0 | Phase 13 observability |

## 2. Local Tool Installation (macOS / Homebrew)

Already verified in workspace:
- `Python 3.12.4`
- `Git 2.50.1`
- `Homebrew` (`/opt/homebrew/bin/brew`)

Install remaining local tools when ready for containers, CLI database access, and Spark:

```bash
# 1. Docker Desktop (provides `docker` and `docker compose`)
brew install --cask docker

# 2. PostgreSQL client tools (`psql`) or full local server
brew install libpq
brew link --force libpq

# 3. Java 17 (required for Phase 6 PySpark)
brew install openjdk@17
echo 'export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"' >> ~/.zshrc

# 4. Database GUI (optional: DBeaver or pgAdmin)
brew install --cask dbeaver-community
```

## 3. Cloud & External Accounts Checklist

Before reaching Phases 7, 14, and 15, prepare accounts for:
- **GitHub**: Remote repository `EnterpriseDataFlow` + GitHub Actions
- **Microsoft Azure**: Resource Group, ADLS Gen2 Storage Account, Budget Alerts
- **Azure Databricks**: Workspace + Unity Catalog + Personal Access Token / Service Principal
- **Power BI Desktop**: Windows VM / Power BI Service for Phase 15 dashboards

## 4. Verifying Your Local Setup

```bash
source .venv/bin/activate
python --version
git --version
pytest -v
```
