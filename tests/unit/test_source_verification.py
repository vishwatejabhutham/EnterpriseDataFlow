"""Tests for Phase 1 external source configuration & live connectivity checks."""

from unittest.mock import Mock, patch

from ingestion.common.verify_sources import (
    check_shopify_config,
    check_stripe_config,
    run_checks,
    verify_shopify_live,
    verify_stripe_live,
)


def test_shopify_config_rejects_placeholders() -> None:
    env = {
        "SHOPIFY_STORE_DOMAIN": "your-dev-store.myshopify.com",
        "SHOPIFY_CLIENT_ID": "",
        "SHOPIFY_CLIENT_SECRET": "",
    }
    res = check_shopify_config(env)
    assert not res.configured
    assert "SHOPIFY_STORE_DOMAIN" in res.message
    assert "SHOPIFY_CLIENT_ID" in res.message


def test_shopify_config_accepts_client_credentials() -> None:
    env = {
        "SHOPIFY_STORE_DOMAIN": "data-engeneering.myshopify.com",
        "SHOPIFY_CLIENT_ID": "client-id-123",
        "SHOPIFY_CLIENT_SECRET": "shpss_example_secret",
    }
    res = check_shopify_config(env)
    assert res.configured
    assert "client credentials" in res.message


def test_stripe_config_requires_test_key_prefix() -> None:
    res = check_stripe_config({"STRIPE_API_KEY": "sk_live_not_allowed"})
    assert not res.configured
    assert "sk_test_" in res.message


def test_valid_offline_config_passes() -> None:
    env = {
        "SHOPIFY_STORE_DOMAIN": "edf-dev.myshopify.com",
        "SHOPIFY_ACCESS_TOKEN": "shpat_example_token",
        "SHOPIFY_WEBHOOK_SECRET": "shpss_example_secret",
        "STRIPE_API_KEY": "sk_test_example_key",
        "STRIPE_WEBHOOK_SECRET": "whsec_example_secret",
    }
    results = run_checks(live=False, env=env)
    assert all(r.configured for r in results)


@patch("ingestion.shopify.auth.requests.post")
@patch("ingestion.common.verify_sources.requests.get")
def test_live_shopify_client_credentials_exchange_and_stripe_check(
    mock_get: Mock, mock_post: Mock
) -> None:
    token_resp = Mock(status_code=200)
    token_resp.json.return_value = {"access_token": "shpca_live_token", "expires_in": 86400}
    mock_post.return_value = token_resp

    shopify_resp = Mock(status_code=200)
    shopify_resp.json.return_value = {"shop": {"name": "data-engeneering"}}
    stripe_resp = Mock(status_code=200)
    stripe_resp.json.return_value = {"livemode": False}
    mock_get.side_effect = [shopify_resp, stripe_resp]

    env = {
        "SHOPIFY_STORE_DOMAIN": "data-engeneering.myshopify.com",
        "SHOPIFY_CLIENT_ID": "client-id-123",
        "SHOPIFY_CLIENT_SECRET": "shpss_example_secret",
        "STRIPE_API_KEY": "sk_test_example_key",
    }
    s_res = verify_shopify_live(env)
    p_res = verify_stripe_live(env)
    assert s_res.live_ok is True
    assert "data-engeneering" in s_res.message
    assert p_res.live_ok is True
    assert "test mode" in p_res.message


@patch("ingestion.common.verify_sources.requests.get")
def test_live_checks_handle_http_errors(mock_get: Mock) -> None:
    mock_get.return_value = Mock(status_code=401)
    env = {
        "SHOPIFY_STORE_DOMAIN": "edf-dev.myshopify.com",
        "SHOPIFY_ACCESS_TOKEN": "shpat_bad",
        "STRIPE_API_KEY": "sk_test_bad",
    }
    assert verify_shopify_live(env).live_ok is False
    assert verify_stripe_live(env).live_ok is False
