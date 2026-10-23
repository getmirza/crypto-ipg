from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, status
from fastapi.responses import JSONResponse
from fastapi_mongo_base.core import app_factory
from fastapi_mongo_base.monitoring.sentry import setup_sentry
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, PlainSerializer

from app.application.payments import CreatePaymentCommand, PaymentNotFound, PaymentService
from app.application.rates import RateService, RateUnavailable, UnsupportedCurrency
from app.config import Settings
from app.domain.payment import BlockchainTransaction, Network, PaymentIntent
from app.infrastructure.markets import HttpMarketFeed
from app.monitoring.sentry_budget import configure_sentry_event_budget
from app.monitoring.sentry_scrub import configure_sentry_secret_scrubber
from app.tracing import install_tracing

DecStr = Annotated[
    Decimal,
    PlainSerializer(lambda value: format(value, "f"), return_type=str, when_used="json"),
]


class CreatePaymentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    amount: Decimal = Field(gt=0, max_digits=36, decimal_places=18)
    currency: str = Field(min_length=2, max_length=16)
    network: Network
    callback_url: HttpUrl


class TransactionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tx_hash: str = Field(min_length=1, max_length=255)
    network: Network
    from_address: str = Field(min_length=1, max_length=255)
    to_address: str = Field(min_length=1, max_length=255)
    amount: Decimal = Field(gt=0, max_digits=36, decimal_places=18)
    currency: str = Field(min_length=2, max_length=16)
    confirmations: int = Field(ge=0)
    block_number: int | None = Field(default=None, ge=0)


class PaymentResponse(BaseModel):
    id: str
    payment_url: str
    amount: Decimal
    currency: str
    network: Network
    wallet_address: str
    status: str
    expires_at: datetime
    tx_hash: str | None = None
    confirmations: int | None = None


class RatePairResponse(BaseModel):
    base: str
    quote: str
    rate: DecStr
    source: str


class RateBookResponse(BaseModel):
    as_of: datetime
    stale: bool
    coin_usd: DecStr
    pairs: list[RatePairResponse]


class QuoteResponse(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    from_currency: str = Field(serialization_alias="from")
    to_currency: str = Field(serialization_alias="to")
    amount_in: DecStr
    amount_out: DecStr
    rate: DecStr
    as_of: datetime
    stale: bool
    source: str


def _public_id(payment_id: UUID) -> str:
    return f"pay_{payment_id.hex}"


def _parse_public_id(value: str) -> UUID:
    try:
        if not value.startswith("pay_"):
            raise ValueError
        return UUID(hex=value[4:])
    except ValueError as exc:
        raise HTTPException(status_code=404, detail="payment not found") from exc


def _response(payment: PaymentIntent, base_url: str) -> PaymentResponse:
    return PaymentResponse(
        id=_public_id(payment.id),
        payment_url=f"{base_url.rstrip('/')}/{_public_id(payment.id)}",
        amount=payment.amount,
        currency=payment.currency,
        network=payment.network,
        wallet_address=payment.wallet_address,
        status=payment.status.value,
        expires_at=payment.expires_at,
        tx_hash=payment.transaction.tx_hash if payment.transaction else None,
        confirmations=payment.transaction.confirmations if payment.transaction else None,
    )


def _rate_overrides(settings: Settings) -> dict[str, Decimal]:
    mapping = {
        "USDT_IRR": settings.rate_usdt_irr,
        "BNB_USDT": settings.rate_bnb_usdt,
        "ETH_USDT": settings.rate_eth_usdt,
        "TRX_USDT": settings.rate_trx_usdt,
        "POL_USDT": settings.rate_pol_usdt,
    }
    return {key: value for key, value in mapping.items() if value is not None}


def _rate_service_from_settings(settings: Settings) -> RateService:
    return RateService(
        HttpMarketFeed(
            nobitex_url=settings.nobitex_orderbook_url,
            tetherland_url=settings.tetherland_url,
            binance_url=settings.binance_ticker_url,
        ),
        coin_usd=settings.coin_usd,
        cache_seconds=settings.rate_cache_seconds,
        stale_after_seconds=settings.rate_stale_after_seconds,
        overrides=_rate_overrides(settings),
    )


def create_app(
    *,
    payment_service: PaymentService,
    api_keys: dict[str, UUID],
    simulation_enabled: bool = False,
    settings: Settings | None = None,
    worker: Callable[[], object] | None = None,
    init_functions: list[Callable[[], object]] | None = None,
    rate_service: RateService | None = None,
    watcher_status: Callable[[], list[dict[str, object]]] | None = None,
) -> FastAPI:
    active_settings = settings or Settings()
    # fmb 1.8.4 exposes setup_sentry but does not invoke it from create_app.
    if setup_sentry(active_settings):
        configure_sentry_event_budget(active_settings.sentry_error_cooldown_seconds)
        configure_sentry_secret_scrubber(
            (
                *active_settings.ethereum_rpc_urls,
                *active_settings.bsc_rpc_urls,
                *active_settings.polygon_rpc_urls,
                *active_settings.tron_rpc_urls,
            ),
            extra=(active_settings.tron_api_key,),
        )
        print(
            f"[crypto-ipg] Sentry initialized "
            f"(environment={active_settings.sentry_environment}, "
            f"release={active_settings.sentry_release})",
            flush=True,
        )
    rates = rate_service or _rate_service_from_settings(active_settings)
    app = app_factory.create_app(
        settings=active_settings,
        title="Crypto IPG",
        version="0.1.2",
        worker=worker,
        init_functions=init_functions,
    )
    install_tracing(app)
    router = APIRouter()

    async def merchant(
        x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
    ) -> UUID:
        merchant_id = api_keys.get(x_api_key or "")
        if merchant_id is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED, detail="invalid API key"
            )
        return merchant_id

    if watcher_status is not None:
        status_source = watcher_status

        # Separate from /ready on purpose: the compose healthcheck must not
        # pull the API out of rotation because one chain's RPC is behind.
        @router.get("/health/watchers")
        async def watcher_health() -> JSONResponse:
            watchers = status_source()
            stalled = [item for item in watchers if item.get("status") == "stalled"]
            return JSONResponse(
                status_code=(
                    status.HTTP_503_SERVICE_UNAVAILABLE if stalled else status.HTTP_200_OK
                ),
                content={
                    "status": "stalled" if stalled else "ok",
                    # True when every stalled watcher is shrinking its lag on
                    # its own: catching up, not stuck.
                    "catching_up": bool(stalled)
                    and all(item.get("catching_up") is True for item in stalled),
                    "watchers": watchers,
                },
            )

    @router.get("/rates", response_model=RateBookResponse)
    async def get_rates() -> RateBookResponse:
        try:
            book = await rates.book()
        except RateUnavailable as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="rates unavailable",
            ) from exc
        return RateBookResponse(
            as_of=book.as_of,
            stale=book.stale,
            coin_usd=book.coin_usd,
            pairs=[
                RatePairResponse(
                    base=pair.base,
                    quote=pair.quote,
                    rate=pair.rate,
                    source=pair.source,
                )
                for pair in book.pairs
            ],
        )

    @router.get("/rates/quote", response_model=QuoteResponse)
    async def get_quote(
        from_currency: Annotated[str, Query(alias="from", min_length=2, max_length=8)],
        to_currency: Annotated[str, Query(alias="to", min_length=2, max_length=8)],
        amount: Annotated[Decimal, Query(gt=0)],
    ) -> QuoteResponse:
        try:
            quote = await rates.quote(
                from_currency=from_currency,
                to_currency=to_currency,
                amount=amount,
            )
        except UnsupportedCurrency as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="unsupported currency",
            ) from exc
        except RateUnavailable as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="rates unavailable",
            ) from exc
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(exc),
            ) from exc
        return QuoteResponse(
            from_currency=quote.from_currency,
            to_currency=quote.to_currency,
            amount_in=quote.amount_in,
            amount_out=quote.amount_out,
            rate=quote.rate,
            as_of=quote.as_of,
            stale=quote.stale,
            source=quote.source,
        )

    @router.post("/payments", response_model=PaymentResponse, status_code=201)
    async def create_payment(
        body: CreatePaymentRequest,
        merchant_id: Annotated[UUID, Depends(merchant)],
        idempotency_key: Annotated[
            str | None, Header(alias="Idempotency-Key")
        ] = None,
    ) -> PaymentResponse:
        if not idempotency_key:
            raise HTTPException(status_code=400, detail="Idempotency-Key is required")
        try:
            payment = await payment_service.create(
                CreatePaymentCommand(
                    merchant_id=merchant_id,
                    idempotency_key=idempotency_key,
                    amount=body.amount,
                    currency=body.currency,
                    network=body.network,
                    callback_url=str(body.callback_url),
                )
            )
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return _response(payment, payment_service.payment_base_url)

    @router.get("/payments/{payment_id}", response_model=PaymentResponse)
    async def get_payment(
        payment_id: str, merchant_id: Annotated[UUID, Depends(merchant)]
    ) -> PaymentResponse:
        try:
            payment = await payment_service.get(_parse_public_id(payment_id), merchant_id)
        except PaymentNotFound as exc:
            raise HTTPException(status_code=404, detail="payment not found") from exc
        return _response(payment, payment_service.payment_base_url)

    if simulation_enabled:

        @router.post("/internal/transactions", response_model=PaymentResponse)
        async def simulate_transaction(
            body: TransactionRequest,
            _merchant_id: Annotated[UUID, Depends(merchant)],
        ) -> PaymentResponse:
            transaction = BlockchainTransaction(
                id=uuid4(),
                tx_hash=body.tx_hash,
                network=body.network,
                from_address=body.from_address,
                to_address=body.to_address,
                amount=body.amount,
                currency=body.currency.upper(),
                confirmations=body.confirmations,
                block_number=body.block_number,
                observed_at=datetime.now(UTC),
            )
            try:
                payment = await payment_service.observe_transaction(transaction)
            except (PaymentNotFound, ValueError) as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
            return _response(payment, payment_service.payment_base_url)

    app.include_router(router, prefix=active_settings.base_path)
    return app
