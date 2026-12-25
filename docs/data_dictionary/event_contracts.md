# Phase 1 — Data Dictionary & Event Contracts

Every event published to Kafka follows a shared **Common Event Envelope** defined in [envelope.py](../../contracts/envelope.py) and topic payload contracts defined in [events.py](../../contracts/events.py). Versioned JSON Schemas live in [`kafka/schemas/`](../../kafka/schemas/).

---

## 1. Common Event Envelope (`event-envelope.v1.json`)

| Field | Type | Required | Description & Validation |
|---|---|---|---|
| `event_id` | `string` | Yes | Unique deterministic or provider-issued ID (`1..128` chars) used for idempotency & deduplication. |
| `event_type` | `string` | Yes | Uppercase snake-case domain event (`^[A-Z0-9_]+$`), e.g. `ORDER_CREATED`. |
| `event_timestamp` | `datetime (UTC)` | Yes | Source event time normalized to ISO-8601 UTC. Naive timestamps are rejected. |
| `source` | `enum` | Yes | Upstream source: `shopify`, `stripe`, `ga4`, or `storefront`. |
| `schema_version` | `string` | Yes | Contract version (`^\d+\.\d+$`), currently `1.0`. |
| `entity_id` | `string` | Yes | Primary business entity key (`order_id`, `payment_id`, `product_id`, `session_id`, `cart_id`) used as Kafka message key. |
| `payload` | `object` | Yes | Topic-specific normalized payload (native raw payload is retained in Bronze). |

> **Freshness Design**: `event_timestamp` always records when the business event occurred at the source. Downstream Bronze/Silver layers record `ingested_at` separately so end-to-end event delay (`ingested_at - event_timestamp`) can be measured accurately.

---

## 2. Kafka Topics & Source-to-Contract Mappings

### 2.1 `commerce.orders` (`ORDER_CREATED`, `ORDER_UPDATED`, `ORDER_CANCELLED`)
Source: **Shopify Admin Orders** ([shopify_order.json](../../contracts/sample_payloads/shopify_order.json)) → [commerce.orders.v1.json](../../kafka/schemas/commerce.orders.v1.json)

| Contract Field | Type | Shopify Source Field | Notes |
|---|---|---|---|
| `order_id` | `string` | `id` | Cast to string; also used as `entity_id`. |
| `customer_id` | `string` | `customer.id` / `customer_id` / `email` | Falls back to `"guest"` if absent. |
| `order_status` | `string` | `cancelled_at`, `financial_status`, `fulfillment_status` | `"cancelled"` when `cancelled_at` is present. |
| `currency` | `string (ISO-4217)` | `currency` | 3-letter uppercase code (e.g. `INR`, `USD`). |
| `total_amount` | `decimal (>= 0)` | `total_price` | Parsed as `Decimal`. |
| `item_count` | `integer (>= 1)` | `sum(line_items[*].quantity)` | Minimum `1`. |
| `updated_at` | `datetime (UTC)` | `updated_at` / `created_at` | Watermark field for incremental extraction. |

### 2.2 `commerce.products` (`PRODUCT_CREATED`, `PRODUCT_UPDATED`)
Source: **Shopify Admin Products** ([shopify_product.json](../../contracts/sample_payloads/shopify_product.json)) → [commerce.products.v1.json](../../kafka/schemas/commerce.products.v1.json)

| Contract Field | Type | Shopify Source Field | Notes |
|---|---|---|---|
| `product_id` | `string` | `id` | Primary product identifier. |
| `title` | `string` | `title` | Product display title. |
| `category` | `string` | `product_type` | Defaults to `"Uncategorized"`. |
| `currency` | `string (ISO-4217)` | Store currency | Defaults to `INR` in mapper unless specified. |
| `price` | `decimal (>= 0)` | `variants[0].price` | Primary variant unit price. |
| `inventory_quantity` | `integer (>= 0)` | `sum(variants[*].inventory_quantity)` | Aggregated non-negative stock across variants. |
| `status` | `string` | `status` | Defaults to `"active"`. |

### 2.3 `payments.events` (`PAYMENT_SUCCEEDED`, `PAYMENT_FAILED`, `REFUND_CREATED`)
Source: **Stripe Test Mode** ([stripe_payment_intent_event.json](../../contracts/sample_payloads/stripe_payment_intent_event.json), [stripe_refund_event.json](../../contracts/sample_payloads/stripe_refund_event.json)) → [payments.events.v1.json](../../kafka/schemas/payments.events.v1.json)

| Contract Field | Type | Stripe Source Field | Notes |
|---|---|---|---|
| `payment_id` | `string` | `data.object.id` (or `payment_intent` for refunds) | Stripe `pi_*` identifier. |
| `order_id` | `string?` | `data.object.metadata.order_id` | Links payment back to Shopify order when provided. |
| `payment_method` | `string` | `payment_method_types[0]` (or `"refund"`) | Payment instrument type. |
| `payment_status` | `string` | `data.object.status` | Native Stripe status (`succeeded`, `requires_payment_method`, etc.). |
| `currency` | `string (ISO-4217)` | `data.object.currency` | Normalized to uppercase. |
| `amount` | `decimal (>= 0)` | `data.object.amount` | Divided by `100` for standard currencies (e.g. `INR`, `USD`); scale `1` for zero-decimal currencies (e.g. `JPY`). |
| `failure_reason` | `string?` | `last_payment_error.message` or `refund.reason` | Diagnostic text for failed payments or refunds. |

### 2.4 `web.events` (`PAGE_VIEWED`, `PRODUCT_VIEWED`, `SEARCH_PERFORMED`) & `cart.events` (`CART_ITEM_ADDED`, `CART_ITEM_REMOVED`, `CHECKOUT_STARTED`)
Sources: **GA4 BigQuery Export** ([ga4_bigquery_row.json](../../contracts/sample_payloads/ga4_bigquery_row.json)) & **First-Party Storefront** ([storefront_web_event.json](../../contracts/sample_payloads/storefront_web_event.json))

- GA4 `event_timestamp` (microseconds since Unix epoch) is converted to UTC `datetime`.
- GA4 nested `event_params` (`ga_session_id`, `page_location`, `search_term`, `currency`, `cart_id`) and `items[0]` (`item_id`, `quantity`, `price`) are flattened into `WebEventPayload` or `CartEventPayload`.

### 2.5 `dead-letter.events`
Contract: [dead-letter.events.v1.json](../../kafka/schemas/dead-letter.events.v1.json)

| Field | Type | Description |
|---|---|---|
| `original_event_id` | `string?` | Original event ID if extractable before failure. |
| `source_topic` | `string` | Intended target topic where validation/processing failed. |
| `failure_reason` | `string` | Validation error or exception message. |
| `failed_at` | `datetime (UTC)` | Timestamp when routed to DLQ. |
| `raw_payload` | `any` | Unmodified raw input preserved for replay after fix. |

---

## 3. Schema Evolution Policy
- Additive optional fields may be introduced within `1.x` (`extra="allow"` on payload models).
- Breaking changes (removing required fields, changing field types or units) require bumping `schema_version` (e.g. `2.0`) and exporting updated schemas via `python -m contracts.export_schemas`.
