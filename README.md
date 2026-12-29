# EnterpriseDataFlow

End-to-end real-world e-commerce data engineering platform combining **API batch ingestion**, **signed webhook events**, and **real-time streaming** into an Azure Lakehouse.

## Architecture Overview

- **External Sources**: Shopify development store (REST/GraphQL + webhooks), Stripe test mode (API + signed webhooks), Google Analytics 4 (BigQuery export), and a custom storefront clickstream event simulator.
- **Ingestion**: Python batch extractors, FastAPI webhook receiver, GA4 BigQuery reader, and Kafka event producers.
- **Event Transport**: Apache Kafka (`commerce.orders`, `payments.events`, `commerce.products`, `web.events`, `cart.events`, `dead-letter.events`) + Schema Registry.
- **Processing & Lakehouse**: PySpark batch + Structured Streaming, Azure ADLS Gen2, Azure Databricks, and Delta Lake (Bronze / Silver / Gold).
- **Analytics & Operations**: dbt models & tests, Apache Airflow (batch orchestration), Unity Catalog, Prometheus & Grafana, GitHub Actions CI/CD, and Power BI.

> See [ADR-001: Source & Platform Architecture](docs/architecture/adr-001-source-architecture.md) for the rationale behind each layer and the supporting role of PostgreSQL.

## Repository Structure

```text
EnterpriseDataFlow/
├── ingestion/
│   ├── shopify/          # Shopify API batch extractors
│   ├── stripe/           # Stripe API batch extractors
│   ├── ga4/              # GA4 BigQuery export reader
│   ├── batch/            # Shared batch runners & reconciliation
│   └── common/           # Retry, pagination, watermark, logging helpers
├── webhooks/
│   └── fastapi_app/      # FastAPI receiver + HMAC signature verification
├── kafka/
│   ├── producers/        # Normalized event producers
│   ├── consumers/        # Consumer groups & DLQ routing
│   ├── schemas/          # Event contracts & Schema Registry definitions
│   └── topics/           # Topic configuration scripts
├── streaming/
│   ├── clickstream/      # First-party browse/search/cart schemas & handlers
│   └── event_simulator/  # Controllable storefront traffic generator
├── spark/
│   ├── batch/            # Historical/batch PySpark jobs
│   ├── streaming/        # Spark Structured Streaming jobs
│   └── common/           # SparkSession, schemas, merge helpers
├── databricks/           # Notebooks, jobs, Databricks Asset Bundles
├── dbt/                  # Staging, intermediate, marts, snapshots, tests, macros
├── airflow/dags/         # Scheduled batch DAGs (streaming runs independently)
├── contracts/            # Cross-layer data contracts
├── quality/              # Validation & quarantine framework
├── monitoring/           # Prometheus & Grafana configs
├── dashboards/           # Power BI semantic model & metric definitions
├── infrastructure/       # Azure IaC & Docker assets
├── tests/                # unit / integration / recovery / performance
└── docs/                 # architecture / setup / data_dictionary / operations
```

## Quickstart (Phase 0)

1. Copy environment template:
   ```bash
   cp .env.example .env
   ```
2. Create and activate `.venv`:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
3. Verify Phase 0 tests and linting:
   ```bash
   ruff check .
   pytest
   ```
4. Start local event transport services (requires Docker Desktop):
   ```bash
   docker compose up -d                        # Kafka + Schema Registry
   docker compose --profile full up -d         # + Optional PostgreSQL metadata, Prometheus, Grafana
   ```

See [Environment Setup Guide](docs/setup/environment_setup.md) for tool installation and compatibility details.

## Implementation Roadmap

- [x] **Phase 0**: Requirements, repository, local environment, ADR
- [x] **Phase 1**: Source access and data contracts (Shopify, Stripe, GA4, clickstream)
- [x] **Phase 2**: Python API batch ingestion (Shopify & Stripe)
- [x] **Phase 3**: FastAPI webhook receiver
- [x] **Phase 4**: Kafka and Schema Registry
- [ ] **Phase 5**: Custom clickstream producer
- [ ] **Phase 6**: PySpark batch and streaming
- [ ] **Phase 7**: Azure ADLS and Databricks
- [ ] **Phase 8**: Bronze / Silver / Gold Medallion layers
- [ ] **Phase 9**: dbt transformations
- [ ] **Phase 10**: Airflow orchestration
- [ ] **Phase 11**: Quality, contracts, and recovery
- [ ] **Phase 12**: Monitoring and CI/CD
- [ ] **Phase 13**: Power BI and performance/cost benchmark
