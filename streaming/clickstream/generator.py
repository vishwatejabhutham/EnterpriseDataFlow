"""First-party storefront clickstream & cart-funnel session generator."""

from __future__ import annotations

import random
import uuid
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from contracts.envelope import EventEnvelope, EventSource
from contracts.events import CartEventPayload, WebEventPayload, validate_topic_event
from streaming.clickstream.catalog import DEFAULT_CATALOG, CatalogProduct


class SessionOutcome(StrEnum):
    BROWSE_ONLY = "browse_only"
    CART_ABANDONED = "cart_abandoned"
    CHECKOUT_STARTED = "checkout_started"


class StorefrontJourneyGenerator:
    """Generates correlated `web.events` and `cart.events` for simulated user sessions."""

    def __init__(
        self,
        catalog: list[CatalogProduct] | None = None,
        *,
        seed: int | None = None,
    ) -> None:
        self.catalog = catalog or list(DEFAULT_CATALOG)
        self._rng = random.Random(seed)

    def _new_id(self, prefix: str) -> str:
        # Deterministic when seeded using rng.getrandbits
        return f"{prefix}-{uuid.UUID(int=self._rng.getrandbits(128)).hex[:12]}"

    def generate_session(
        self,
        *,
        outcome: SessionOutcome | None = None,
        start_time: datetime | None = None,
        customer_id: str | None = None,
    ) -> list[tuple[str, EventEnvelope]]:
        """Generate a chronologically ordered sequence of `(topic, EventEnvelope)` events."""
        chosen_outcome = outcome or self._rng.choices(
            [
                SessionOutcome.BROWSE_ONLY,
                SessionOutcome.CART_ABANDONED,
                SessionOutcome.CHECKOUT_STARTED,
            ],
            weights=[0.50, 0.30, 0.20],
            k=1,
        )[0]

        ts = (start_time or datetime.now(UTC)).astimezone(UTC)
        session_id = self._new_id("sess")
        anonymous_id = self._new_id("anon")
        cart_id = self._new_id("cart")
        cust_id = customer_id or (
            f"cust-{self._rng.randint(1000, 9999)}" if self._rng.random() < 0.6 else None
        )
        product = self._rng.choice(self.catalog)
        events: list[tuple[str, EventEnvelope]] = []

        def _web(event_type: str, page_url: str, *, product_id: str | None = None,
                 search_query: str | None = None) -> None:
            nonlocal ts
            payload = WebEventPayload(
                session_id=session_id,
                anonymous_id=anonymous_id,
                customer_id=cust_id,
                page_url=page_url,
                product_id=product_id,
                search_query=search_query,
            )
            env = EventEnvelope(
                event_id=self._new_id("evt-web"),
                event_type=event_type,
                event_timestamp=ts,
                source=EventSource.STOREFRONT,
                schema_version="1.0",
                entity_id=session_id,
                payload=payload.model_dump(mode="json"),
            )
            events.append(
                ("web.events", validate_topic_event("web.events", env.model_dump(mode="json")))
            )
            ts = ts + timedelta(seconds=self._rng.randint(5, 45))

        def _cart(event_type: str, quantity: int = 1) -> None:
            nonlocal ts
            payload = CartEventPayload(
                cart_id=cart_id,
                session_id=session_id,
                customer_id=cust_id,
                product_id=product.product_id,
                quantity=quantity,
                currency=product.currency,
                unit_price=product.price,
            )
            env = EventEnvelope(
                event_id=self._new_id("evt-cart"),
                event_type=event_type,
                event_timestamp=ts,
                source=EventSource.STOREFRONT,
                schema_version="1.0",
                entity_id=cart_id,
                payload=payload.model_dump(mode="json"),
            )
            events.append(
                ("cart.events", validate_topic_event("cart.events", env.model_dump(mode="json")))
            )
            ts = ts + timedelta(seconds=self._rng.randint(5, 45))

        # Step 1: Landing page + optional search + product view
        _web("PAGE_VIEWED", "/")
        search_term = product.title.split()[0].lower()
        _web("SEARCH_PERFORMED", f"/search?q={search_term}", search_query=search_term)
        _web("PRODUCT_VIEWED", f"/products/{product.product_id}", product_id=product.product_id)

        if chosen_outcome == SessionOutcome.BROWSE_ONLY:
            return events

        # Step 2: Add item to cart
        qty = self._rng.randint(1, 3)
        _cart("CART_ITEM_ADDED", quantity=qty)

        if chosen_outcome == SessionOutcome.CART_ABANDONED:
            if self._rng.random() < 0.35:
                _cart("CART_ITEM_REMOVED", quantity=1)
            return events

        # Step 3: Proceed to checkout
        _cart("CHECKOUT_STARTED", quantity=qty)
        return events
