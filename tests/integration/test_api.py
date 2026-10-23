from decimal import Decimal
from uuid import uuid4

import pytest
from app.api.main import create_app
from app.application.payments import PaymentService
from app.application.rates import RateService
from app.domain.payment import Network
from app.infrastructure.memory import (
    InMemoryEventPublisher,
    InMemoryPaymentRepository,
    StaticMarketFeed,
    StaticProvider,
)
from httpx import ASGITransport, AsyncClient


def _rate_service() -> RateService:
    return RateService(
        StaticMarketFeed(
            usdt_per_irt=Decimal("1000000"),
            asset_usdt={
                "BNB": Decimal("600"),
                "ETH": Decimal("4000"),
                "TRX": Decimal("0.20"),
                "POL": Decimal("0.50"),
            },
        ),
        coin_usd=Decimal("0.01"),
    )


@pytest.fixture
def api() -> tuple[object, InMemoryEventPublisher]:
    repository = InMemoryPaymentRepository()
    events = InMemoryEventPublisher()
    service = PaymentService(
        repository=repository,
        providers={Network.TRON: StaticProvider(Network.TRON, confirmations=20)},
        events=events,
        payment_base_url="https://gateway.example/pay",
    )
    return (
        create_app(
            payment_service=service,
            api_keys={"test-key": uuid4()},
            simulation_enabled=True,
            rate_service=_rate_service(),
        ),
        events,
    )


async def test_create_and_get_payment(api: tuple[object, InMemoryEventPublisher]) -> None:
    app, _ = api
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        created = await client.post(
            "/api/crypto/v1/payments",
            headers={"X-API-Key": "test-key", "Idempotency-Key": "order-1"},
            json={
                "amount": "100",
                "currency": "USDT",
                "network": "TRON",
                "callback_url": "https://merchant.example/callback",
            },
        )
        assert created.status_code == 201, created.text
        fetched = await client.get(
            f"/api/crypto/v1/payments/{created.json()['id']}",
            headers={"X-API-Key": "test-key"},
        )

    assert created.status_code == 201
    assert created.json()["payment_url"].endswith(created.json()["id"])
    assert created.json()["status"] == "WAITING_PAYMENT"
    assert fetched.status_code == 200
    assert fetched.json()["id"] == created.json()["id"]


async def test_authentication_and_idempotency_header_are_required(
    api: tuple[object, InMemoryEventPublisher],
) -> None:
    app, _ = api
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        no_auth = await client.post("/api/crypto/v1/payments", json={})
        no_key = await client.post(
            "/api/crypto/v1/payments",
            headers={"X-API-Key": "test-key"},
            json={
                "amount": "1",
                "currency": "USDT",
                "network": "TRON",
                "callback_url": "https://merchant.example/callback",
            },
        )

    assert no_auth.status_code == 401
    assert no_key.status_code == 400


async def test_simulated_transaction_completes_payment_and_emits_paid_event(
    api: tuple[object, InMemoryEventPublisher],
) -> None:
    app, events = api
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        created = await client.post(
            "/api/crypto/v1/payments",
            headers={"X-API-Key": "test-key", "Idempotency-Key": "order-2"},
            json={
                "amount": "5",
                "currency": "USDT",
                "network": "TRON",
                "callback_url": "https://merchant.example/callback",
            },
        )
        assert created.status_code == 201, created.text
        body = created.json()
        observed = await client.post(
            "/api/crypto/v1/internal/transactions",
            headers={"X-API-Key": "test-key"},
            json={
                "tx_hash": "tx-e2e",
                "network": "TRON",
                "from_address": "sender",
                "to_address": body["wallet_address"],
                "amount": "5",
                "currency": "USDT",
                "confirmations": 20,
            },
        )

    assert observed.status_code == 200
    assert observed.json()["status"] == "PAID"
    assert len([event for event in events.items if event.event_type == "payment.paid"]) == 1


async def test_rates_are_public(api: tuple[object, InMemoryEventPublisher]) -> None:
    app, _ = api
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/api/crypto/v1/rates")

    assert response.status_code == 200, response.text
    body = response.json()
    pairs = {(item["base"], item["quote"]): item for item in body["pairs"]}
    assert body["coin_usd"] == "0.01"
    assert pairs[("USD", "IRR")]["rate"] == "10000000"
    assert pairs[("BNB", "USD")]["rate"] == "600"
    assert pairs[("COIN", "USD")]["rate"] == "0.01"


async def test_quote_converts_usd_to_bnb_without_api_key(
    api: tuple[object, InMemoryEventPublisher],
) -> None:
    app, _ = api
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            "/api/crypto/v1/rates/quote",
            params={"from": "USD", "to": "BNB", "amount": "0.10"},
        )

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["from"] == "USD"
    assert body["to"] == "BNB"
    assert body["amount_out"] == "0.00016667"


async def test_quote_rejects_unsupported_currency(
    api: tuple[object, InMemoryEventPublisher],
) -> None:
    app, _ = api
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            "/api/crypto/v1/rates/quote",
            params={"from": "EUR", "to": "USDT", "amount": "1"},
        )

    assert response.status_code == 400


@pytest.mark.parametrize(
    ("state", "catching_up", "code", "overall_catching_up"),
    [
        ("ok", False, 200, False),
        ("stalled", False, 503, False),
        # Catching up still answers 503, but says so.
        ("stalled", True, 503, True),
    ],
)
async def test_watcher_health_reports_lag_without_touching_readiness(
    state: str, catching_up: bool, code: int, overall_catching_up: bool
) -> None:
    service = PaymentService(
        repository=InMemoryPaymentRepository(),
        providers={Network.TRON: StaticProvider(Network.TRON, confirmations=20)},
        events=InMemoryEventPublisher(),
        payment_base_url="https://gateway.example/pay",
    )
    watchers = [
        {
            "network": "BSC",
            "status": state,
            "catching_up": catching_up,
            "cursor": 10,
            "head": 40,
            "lag_blocks": 30,
        },
        {
            "network": "TRON",
            "status": "ok",
            "catching_up": False,
            "cursor": 5,
            "head": 6,
            "lag_blocks": 1,
        },
    ]
    app = create_app(
        payment_service=service,
        api_keys={"test-key": uuid4()},
        rate_service=_rate_service(),
        watcher_status=lambda: watchers,
    )
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/api/crypto/v1/health/watchers")

    assert response.status_code == code
    assert response.json()["status"] == state
    assert response.json()["catching_up"] is overall_catching_up
    assert response.json()["watchers"][0]["lag_blocks"] == 30
    assert response.json()["watchers"][0]["catching_up"] is catching_up
