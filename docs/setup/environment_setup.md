# Phase 0 — Environment Setup & Compatibility Guide

## 1. Compatibility Matrix

| Component | Target Version | Notes |
|---|---|---|
| Python | 3.12.x | Verified with `.venv` on macOS Apple Silicon |
| FastAPI / Uvicorn | 0.115.5 / 0.32.1 | Phase 3 webhook receiver |
| Apache Kafka | 3.7.1 (KRaft mode) | Single-node broker without ZooKeeper |
| Confluent Schema Registry | 7.7.1 | Event contract & compatibility checks |
| Java (for Spark) | OpenJDK 17 | Required for Apache Spark 3.5.x (Phase 6+) |
| Apache Spark | 3.5.x + Delta Lake 3.2.x | Phase 6+ batch & Structured Streaming |
| PostgreSQL (optional) | 16 (`postgres:16-alpine`) | Metadata/watermarks/Airflow state (`metadata` profile) |
| Prometheus / Grafana | 2.55.1 / 11.3.0 | Phase 12 observability (`monitoring` profile) |

## 2. Local Tool Installation (macOS / Homebrew)

Verified on this machine:
- `Python 3.12.4`
- `Git 2.50.1`
- `Homebrew` (`/opt/homebrew/bin/brew`)

Install remaining local tools when ready for containers and PySpark:

```bash
# 1. Docker Desktop (provides `docker` and `docker compose`)
brew install --cask docker

# 2. Java 17 (required for Phase 6 PySpark)
brew install openjdk@17
echo 'export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"' >> ~/.zshrc
```

## 3. External Sandbox / Cloud Accounts Checklist

For Phases 1–3 and 7–13:
- **Shopify Partner / Development Store**: Admin API access token + Webhook signing secret (test data only).
- **Stripe Account (Test Mode)**: `sk_test_*` API key + `whsec_*` webhook secret.
- **Google Analytics 4 + BigQuery**: GA4 property linked to BigQuery export + least-privilege GCP service account (optional if scoped later).
- **Microsoft Azure & Databricks**: Resource Group, ADLS Gen2 storage account, Azure Databricks workspace, budget alerts.
- **GitHub & Power BI Desktop**: Remote Git repository + GitHub Actions + Power BI Desktop.
