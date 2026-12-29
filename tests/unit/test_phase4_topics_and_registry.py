"""Phase 4 Step 1 tests: Kafka topic provisioning and Schema Registry client."""

from concurrent.futures import Future
from unittest.mock import Mock

from kafka.schemas.registry_client import TOPIC_SCHEMA_FILES, SchemaRegistryClient
from kafka.topics.config import DEFAULT_TOPIC_SPECS, ensure_topics


def test_default_topic_specs_cover_all_architecture_topics() -> None:
    names = {spec.name for spec in DEFAULT_TOPIC_SPECS}
    assert names == {
        "commerce.orders",
        "payments.events",
        "commerce.products",
        "web.events",
        "cart.events",
        "dead-letter.events",
    }
    assert all(spec.compression_type == "lz4" for spec in DEFAULT_TOPIC_SPECS)


def test_ensure_topics_creates_only_missing_topics() -> None:
    admin = Mock()
    metadata = Mock()
    metadata.topics = {"commerce.orders": Mock(), "web.events": Mock()}
    admin.list_topics.return_value = metadata

    def _create_topics(new_topics):
        out = {}
        for t in new_topics:
            fut: Future = Future()
            fut.set_result(None)
            out[t.topic] = fut
        return out

    admin.create_topics.side_effect = _create_topics
    statuses = ensure_topics("localhost:9092", admin_client=admin)

    assert statuses["commerce.orders"] == "exists"
    assert statuses["web.events"] == "exists"
    assert statuses["payments.events"] == "created"
    assert statuses["dead-letter.events"] == "created"
    assert admin.create_topics.call_count == 1
    assert len(admin.create_topics.call_args.args[0]) == 4


def test_schema_registry_client_registers_and_checks_compatibility() -> None:
    session = Mock()
    put_resp = Mock(status_code=200)
    put_resp.json.return_value = {"compatibility": "BACKWARD"}
    post_reg_resp = Mock(status_code=200)
    post_reg_resp.json.return_value = {"id": 101}
    post_compat_404 = Mock(status_code=404)
    post_compat_ok = Mock(status_code=200)
    post_compat_ok.json.return_value = {"is_compatible": True}

    session.put.return_value = put_resp
    session.post.side_effect = [post_reg_resp] * len(TOPIC_SCHEMA_FILES) + [
        post_compat_404,
        post_compat_ok,
    ]

    client = SchemaRegistryClient("http://localhost:8081", session=session)
    registered = client.register_all_topic_schemas()
    assert len(registered) == len(TOPIC_SCHEMA_FILES)
    assert all(sid == 101 for sid in registered.values())

    assert client.check_compatibility("commerce.orders-value", {"type": "object"}) is True
    assert client.check_compatibility("commerce.orders-value", {"type": "object"}) is True
