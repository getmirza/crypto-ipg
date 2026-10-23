import json
from typing import Any

import httpx
import pytest
import sentry_sdk
import sentry_sdk.scope
from sentry_sdk.integrations.httpx import HttpxIntegration
from sentry_sdk.transport import Transport

from app.domain.payment import Network
from app.infrastructure.evm_rpc import EvmRpcGateway
from app.infrastructure.rpc_errors import RpcResponseError
from app.monitoring.sentry_scrub import (
    REDACTED,
    configure_sentry_secret_scrubber,
    scrub,
    url_secrets,
)

_PATH_KEY = "0123456789abcdef0123456789abcdef"
_QUERY_KEY = "s3cr3t-query-key"
_TRON_KEY = "tron-api-key-7f3a9c"


def test_url_secrets_keeps_hosts_and_short_path_segments() -> None:
    secrets = url_secrets(
        [
            f"https://bsc-mainnet.nodereal.io/v1/{_PATH_KEY}",
            f"https://rpc.example/?apikey={_QUERY_KEY}",
            "https://user:hunter2-password@auth.example/rpc",
            "https://polygon-bor.publicnode.com",
            "https://rpc.ankr.com/bsc",
        ],
        extra=[_TRON_KEY, None, ""],
    )

    assert set(secrets) == {_PATH_KEY, _QUERY_KEY, "hunter2-password", _TRON_KEY}
    assert scrub(
        {"crumbs": [f"POST https://bsc-mainnet.nodereal.io/v1/{_PATH_KEY}"], "n": 3},
        secrets,
    ) == {"crumbs": [f"POST https://bsc-mainnet.nodereal.io/v1/{REDACTED}"], "n": 3}


async def test_rpc_keys_never_reach_sentry(monkeypatch: pytest.MonkeyPatch) -> None:
    # Keep the processor out of the process-wide list other tests share.
    monkeypatch.setattr(sentry_sdk.scope, "global_event_processors", [])
    keyed = f"https://bsc-mainnet.nodereal.io/v1/{_PATH_KEY}"
    query_keyed = f"https://rpc.example/?apikey={_QUERY_KEY}"
    captured: list[dict[str, Any]] = []

    class _Discard(Transport):
        def capture_envelope(self, envelope: Any) -> None:
            del envelope

    def keep(event: Any, hint: Any) -> None:
        captured.append(event)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "nope"}},
        )

    sentry_sdk.init(
        dsn="https://public@sentry.invalid/1",
        transport=_Discard,
        default_integrations=False,
        integrations=[HttpxIntegration()],
        send_client_reports=False,
        before_send=keep,
    )
    try:
        configure_sentry_secret_scrubber(
            [keyed, query_keyed, "https://polygon-bor.publicnode.com"], extra=[_TRON_KEY]
        )
        headers = {"TRON-PRO-API-KEY": _TRON_KEY}  # a frame local, like httpx's
        gateway = EvmRpcGateway(
            network=Network.BSC,
            rpc_url=[keyed, query_keyed],
            tokens={},
            native_currency="BNB",
            client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )
        with sentry_sdk.isolation_scope():
            try:
                await gateway.latest_block()
            except RpcResponseError:
                sentry_sdk.capture_exception()
        assert headers["TRON-PRO-API-KEY"] == _TRON_KEY
    finally:
        sentry_sdk.get_client().close()
        sentry_sdk.get_global_scope().set_client(None)

    assert len(captured) == 1
    event = captured[0]
    crumbs = [c for c in event["breadcrumbs"]["values"] if c.get("category") == "httplib"]
    assert len(crumbs) == 2  # both endpoints were called and recorded
    frames = event["exception"]["values"][0]["stacktrace"]["frames"]
    assert any("vars" in frame for frame in frames)
    text = json.dumps(event, default=str)
    for secret in (_PATH_KEY, _QUERY_KEY, _TRON_KEY):
        assert secret not in text
    assert "bsc-mainnet.nodereal.io" in text
