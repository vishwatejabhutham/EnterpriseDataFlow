# Phase 3 — FastAPI Webhook Receiver Runbook

## 1. Start the Webhook Receiver Locally

Ensure `.env` has `SHOPIFY_WEBHOOK_SECRET` (or `SHOPIFY_CLIENT_SECRET`) and `STRIPE_WEBHOOK_SECRET`:

```bash
.venv/bin/uvicorn webhooks.fastapi_app.main:app --reload --host 0.0.0.0 --port 8000
```

Verify health:

```bash
curl http://127.0.0.1:8000/health
```

---

## 2. Send Local Signed Test Webhooks

Use [send_test_webhook.py](../../webhooks/fastapi_app/send_test_webhook.py) to sign and deliver sample payloads locally:

```bash
# Shopify order webhook (uses SHOPIFY_WEBHOOK_SECRET from .env)
.venv/bin/python -m webhooks.fastapi_app.send_test_webhook --provider shopify --topic orders/create

# Stripe PaymentIntent webhook (uses STRIPE_WEBHOOK_SECRET from .env)
.venv/bin/python -m webhooks.fastapi_app.send_test_webhook --provider stripe
```

Spooled events land in:
- Validated envelopes: `data/webhooks/spool/topic=<topic>/dt=YYYY-MM-DD/events.jsonl`
- Invalid payloads (DLQ): `data/webhooks/dlq/dt=YYYY-MM-DD/events.jsonl`

---

## 3. Connect Real Stripe & Shopify Test Webhooks

### Stripe CLI (local forwarding without exposing public ports)
```bash
brew install stripe/stripe-cli/stripe
stripe login
stripe listen --forward-to http://127.0.0.1:8000/webhooks/stripe
```
Copy the printed `whsec_...` signing secret into `STRIPE_WEBHOOK_SECRET` in `.env`, then trigger test events:
```bash
stripe trigger payment_intent.succeeded
```

### Shopify Dev Store Webhooks
Shopify requires an **HTTPS** callback URL (such as a Cloudflare Tunnel or ngrok URL during local dev) registered under your Shopify app configuration or Admin API webhook subscriptions for:
- `orders/create`, `orders/updated`, `orders/cancelled`
- `products/create`, `products/update`
