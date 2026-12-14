# EnterpriseDataFlow

End-to-end batch and real-time e-commerce data engineering platform implementing the full data lifecycle:

**Ingest → Validate → Process → Store → Transform → Orchestrate → Monitor → Recover → Analyze**

## Architecture Overview

- **Sources**: Operational PostgreSQL DB, REST APIs, CSV/product catalog files, and streaming website/cart events
- **Ingestion & CDC**: Python batch/API extractors, Apache Kafka + Schema Registry, Debezium PostgreSQL CDC
- **Processing & Lakehouse**: Apache Spark / PySpark (batch & Structured Streaming), ADLS Gen2, Azure Databricks, Delta Lake (Bronze / Silver / Gold)
- **Transformation & Quality**: dbt models & snapshots, data contracts, quarantine tables, automated quality & idempotency tests
- **Orchestration & Observability**: Apache Airflow, Prometheus, Grafana, GitHub Actions CI/CD, Power BI

## Repository Structure

```text
EnterpriseDataFlow/
├── ingestion/        # API, batch, and database extraction modules
├── kafka/            # Producers, consumers, topic configs, event schemas
├── cdc/              # Debezium connector configs and CDC processing
├── spark/            # PySpark batch and streaming jobs
├── databricks/       # Databricks notebooks, jobs, and bundle resources
├── dbt/              # Staging, intermediate, mart models, snapshots, tests
├── airflow/          # Airflow DAGs for batch orchestration
├── contracts/        # Data contracts and schema policies
├── quality/          # Data validation and quarantine framework
├── monitoring/       # Prometheus and Grafana configurations
├── dashboards/       # Power BI reports and metric definitions
├── infrastructure/   # Azure IaC and Docker configurations
├── tests/            # Unit, integration, recovery, and performance tests
└── docs/             # Architecture, setup, data dictionary, runbooks, benchmarks
```

## Quickstart (Phase 0)

1. Copy environment variables:
   ```bash
   cp .env.example .env
   ```
2. Create and activate the Python virtual environment:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
3. Run Phase 0 validation tests:
   ```bash
   pytest
   ```
4. Start local infrastructure (requires Docker Desktop):
   ```bash
   docker compose up -d                 # PostgreSQL (logical replication enabled)
   docker compose --profile streaming up -d   # + Kafka & Schema Registry
   docker compose --profile full up -d        # Full local stack
   ```

See [Environment Setup Guide](docs/setup/environment_setup.md) for tool installation and version compatibility details.

## Implementation Roadmap

- [x] **Phase 0**: Requirement Analysis and Environment Setup
- [ ] **Phase 1**: Business Database and Dataset Design (PostgreSQL)
- [ ] **Phase 2**: Python API and Batch Ingestion
- [ ] **Phase 3**: PostgreSQL Database Ingestion
- [ ] **Phase 4**: Apache Kafka Streaming & Schema Registry
- [ ] **Phase 5**: Change Data Capture (Debezium)
- [ ] **Phase 6**: Apache Spark & PySpark Processing
- [ ] **Phase 7**: Azure, Databricks, and Delta Lake
- [ ] **Phase 8**: Medallion Architecture (Bronze / Silver / Gold)
- [ ] **Phase 9**: dbt Transformation Layer
- [ ] **Phase 10**: Apache Airflow Orchestration
- [ ] **Phase 11**: Data Quality and Data Contracts
- [ ] **Phase 12**: Idempotency, Recovery, and Fault Tolerance
- [ ] **Phase 13**: Monitoring and Observability
- [ ] **Phase 14**: CI/CD and Cloud Deployment
- [ ] **Phase 15**: Power BI Dashboards
- [ ] **Phase 16**: Performance and Cost Optimization
