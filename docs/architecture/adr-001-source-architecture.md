# ADR-001: Real-World E-Commerce Data Source & Platform Architecture

- **Status**: Accepted
- **Date**: 2026-12-14
- **Context**: EnterpriseDataFlow aims to reflect production-grade e-commerce data engineering rather than relying solely on locally generated synthetic PostgreSQL tables.

## Decision

1. **Primary Data Sources**:
   - **Shopify Development Store** (REST/GraphQL API + webhooks) for products, customers, orders, order updates, and inventory changes.
   - **Stripe Test Mode** (API + signed webhooks) for payment intents, payment successes/failures, and refunds.
   - **Google Analytics 4 (GA4)** via BigQuery Export for website sessions and engagement analytics.
   - **First-Party Custom Storefront / Event Simulator** publishing browse, search, and cart events (`web.events`, `cart.events`) for controllable real-time streaming and load testing.

2. **Separation of Concerns Across Layers**:
   - **Ingestion**: Python batch extractors (pagination, rate limits, exponential backoff, incremental watermarks) + FastAPI webhook receiver (HMAC signature verification, fast acknowledgement, async enqueue).
   - **Event Transport**: Apache Kafka + Schema Registry (`commerce.orders`, `payments.events`, `commerce.products`, `web.events`, `cart.events`, `dead-letter.events`) using a normalized internal event envelope (`event_id`, `event_type`, `event_timestamp`, `source`, `schema_version`, `entity_id`, `payload`) while keeping raw payloads intact for Bronze.
   - **Processing**: Apache Spark / PySpark batch and Structured Streaming.
   - **Storage & Lakehouse**: Azure ADLS Gen2 + Azure Databricks + Delta Lake organized into Bronze, Silver, and Gold layers.
   - **Transformation & Orchestration**: dbt for SQL models/tests/snapshots; Apache Airflow for scheduled batch workflows (while Spark streaming runs continuously and independently).

3. **Role of PostgreSQL & Debezium**:
   - PostgreSQL is **not** the primary source of business records. It is kept optional (`postgres-metadata` service in `docker-compose.yml`) for supporting state such as extraction watermarks, pipeline run metadata, or Airflow backend state.
   - Debezium CDC is excluded from the core stack and would only be introduced as an explicit optional extension if a supporting operational database table genuinely requires CDC.

## Consequences

- Pipelines must handle real SaaS ingestion challenges: API pagination, rate limiting, webhook signature verification, duplicate webhook delivery, out-of-order timestamps, and schema evolution.
- Local development remains lightweight and reproducible via Docker Compose (Kafka + Schema Registry), FastAPI, and local storage before deploying workloads to Azure Databricks and ADLS Gen2.
