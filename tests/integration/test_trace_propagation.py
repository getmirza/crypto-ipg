"""crypto-ipg: ingress echo and the signed merchant callback keep the trace ID."""

import re
from uuid import uuid4

import httpx
from app.api.main import create_app
from app.application.payments import PaymentService
from app.domain.payment import Network
from app.infrastructure.http import HttpxCallbackSender
from app.infrastructure.memory import (
    InMemoryEventPublisher,
    InMemoryPaymentRepository,
    StaticProvider,
)
from app.tracing import trace_scope

UUID7 = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
INBOUND = "0192f3a4-5b6c-7d8e-9f01-23456789eeee"
SIGNATURE = "sha256=signed-body-digest"


def _app():
    service = PaymentService(
        repository=InMemoryPaymentRepository(),
        providers={Network.TRON: StaticProvider(Network.TRON, confirmations=20)},
        events=InMemoryEventPublisher(),
        payment_base_url="https://gateway.example/pay",
    )
    return create_app(payment_service=service, api_keys={"test-key": uuid4()})


async def test_ingress_echoes_valid_and_replaces_forged_trace_ids() -> None:
    path = f"/api/crypto/v1/payments/{uuid4()}"
    headers = {"X-API-Key": "test-key"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=_app()), base_url="http://test") as client:
        ok = await client.get(path, headers={**headers, "X-Trace-ID": INBOUND})
        forged = await client.get(path, headers={**headers, "X-Trace-ID": "a" * 500})
        unauthorized = await client.get(path, headers={"X-Trace-ID": INBOUND})
    assert ok.headers["X-Trace-ID"] == INBOUND
    assert UUID7.match(forged.headers["X-Trace-ID"])
    assert unauthorized.status_code == 401
    assert unauthorized.headers["X-Trace-ID"] == INBOUND


async def test_merchant_callback_carries_trace_and_keeps_signature(monkeypatch) -> None:
    seen: list[httpx.Request] = []

    async def handle(self, request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(204, request=request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", handle)
    with trace_scope(INBOUND):
        status = await HttpxCallbackSender().post(
            "https://getmirza.ir/api/shop/v1/purchases/p1/crypto-callback",
            b"{}",
            {"X-Callback-Signature": SIGNATURE},
        )
        await HttpxCallbackSender().post("https://merchant.example/hook", b"{}", {})
    assert status == 204
    assert seen[0].headers["X-Trace-ID"] == INBOUND
    assert seen[0].headers["X-Callback-Signature"] == SIGNATURE
    assert "X-Trace-ID" not in seen[1].headers  # external merchant URL
