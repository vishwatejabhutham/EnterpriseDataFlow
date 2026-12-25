# Phase 1 — External Source Access Setup (Shopify, Stripe, GA4)

> **Security Rule**: Put credentials **only** in your local `.env` file (which is excluded by `.gitignore`). Never put real keys or tokens in `.env.example` or commit them to Git.

---

## 1. Shopify Development Store

In `.env`, configure your store domain and Dev Dashboard app credentials:

```dotenv
SHOPIFY_STORE_DOMAIN=your-dev-store.myshopify.com
SHOPIFY_CLIENT_ID=your_client_id
SHOPIFY_CLIENT_SECRET=shpss_...
SHOPIFY_API_VERSION=2025-10
SHOPIFY_WEBHOOK_SECRET=shpss_...
```

*(If your store uses a legacy custom app static token instead, you can set `SHOPIFY_ACCESS_TOKEN=shpat_...` instead of `SHOPIFY_CLIENT_ID` / `SHOPIFY_CLIENT_SECRET`.)*

### How to get `SHOPIFY_STORE_DOMAIN`, `SHOPIFY_CLIENT_ID`, and `SHOPIFY_CLIENT_SECRET`
1. Open your **Shopify Dev Dashboard** (linked from **Settings → Apps and sales channels → Develop apps** in Shopify Admin).
2. Create or open your app (e.g., `EnterpriseDataFlow`).
3. Under your app's **Access / Configuration**, add these Admin API scopes:
   - `read_orders`
   - `read_products`
   - `read_customers`
   - `read_inventory`
4. Release the app version and **Install** it on your development store (`<your-store>.myshopify.com`).
5. Under app **Settings**, copy **Client ID** into `SHOPIFY_CLIENT_ID` and **Client Secret** (`shpss_...`) into both `SHOPIFY_CLIENT_SECRET` and `SHOPIFY_WEBHOOK_SECRET`.
   Our `ShopifyAuthClient` automatically exchanges them via Shopify's Client Credentials Grant (`POST /admin/oauth/access_token`) for a 24-hour Admin API access token.

*(Create 2–3 test products, customers, and draft/test orders in your dev store for Phase 2 ingestion tests.)*

---

## 2. Stripe Test Mode

You need two values in `.env`:

```dotenv
STRIPE_API_KEY=sk_test_...
STRIPE_WEBHOOK_SECRET=whsec_...
```

### How to get Stripe test keys
1. Sign into the [Stripe Dashboard](https://dashboard.stripe.com/) and toggle **Test mode** ON (top right).
2. Go to **Developers → API keys** and copy the **Secret key** (`sk_test_...`) into `STRIPE_API_KEY`.
3. For `STRIPE_WEBHOOK_SECRET`:
   - Either install the Stripe CLI (`brew install stripe/stripe-cli/stripe`) and run `stripe listen --forward-to localhost:8000/webhooks/stripe` in Phase 3 to get your local `whsec_...` signing secret, **or**
   - Register a webhook endpoint under **Developers → Webhooks** and copy its signing secret (`whsec_...`).

---

## 3. Google Analytics 4 → BigQuery Export (Optional / Scoped Later)

When ready to include GA4 website data:
1. Create a GA4 property and a Google Cloud project with BigQuery enabled.
2. In GA4 **Admin → BigQuery Links**, link your GCP project and enable Daily (and optionally Streaming) export.
3. Create a least-privilege GCP service account with `BigQuery Data Viewer` + `BigQuery Job User`, download its JSON key **outside** the repository, and set:
   ```dotenv
   GCP_PROJECT_ID=your-gcp-project-id
   GA4_PROPERTY_ID=123456789
   GA4_BIGQUERY_DATASET=analytics_123456789
   GOOGLE_APPLICATION_CREDENTIALS=/absolute/path/to/sa-key.json
   ```

---

## 4. Verify Configuration

After editing `.env`, run:

```bash
# Offline check (confirms required keys are populated, never prints secrets)
.venv/bin/python -m ingestion.common.verify_sources

# Live API check (calls Shopify /shop.json and Stripe /v1/balance)
.venv/bin/python -m ingestion.common.verify_sources --live
```
