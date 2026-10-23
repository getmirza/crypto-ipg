from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import NoReturn
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from app.application.ports import (
    ApplicationEvent,
    BlockchainProvider,
    EventPublisher,
    PaymentRepository,
)
from app.domain.payment import (
    BlockchainTransaction,
    InvalidPaymentTransition,
    Network,
    PaymentIntent,
    PaymentStatus,
)


class PaymentNotFound(LookupError):
    pass


class TransferRejected(ValueError):
    """
    A transfer reached a payment address but cannot settle that payment.

    The service has already recorded it as a ``payment.transfer_rejected``
    outbox event, so the watcher can log it and keep scanning.
    """

    def __init__(
        self,
        *,
        reason: str,
        detail: str,
        payment: PaymentIntent,
        transaction: BlockchainTransaction,
    ) -> None:
        super().__init__(f"{reason}: {detail}")
        self.reason = reason
        self.detail = detail
        self.payment_id = payment.id
        self.payment_status = payment.status
        self.expected_amount = payment.amount
        self.expected_currency = payment.currency
        self.transaction = transaction


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _is_recorded_transfer(payment: PaymentIntent, transaction: BlockchainTransaction) -> bool:
    """True when ``transaction`` is the transfer already stored on ``payment``."""
    stored = payment.transaction
    return (
        stored is not None
        and stored.to_address.lower() == transaction.to_address.lower()
        and stored.currency.upper() == transaction.currency.upper()
        and stored.amount == transaction.amount
    )


def _mismatch_reason(payment: PaymentIntent, transaction: BlockchainTransaction) -> str:
    if transaction.network is not payment.network:
        return "network_mismatch"
    if transaction.currency.upper() != payment.currency:
        return "currency_mismatch"
    if transaction.amount < payment.amount:
        return "underpaid"
    if transaction.amount > payment.amount:
        return "overpaid"
    return "mismatch"


@dataclass(frozen=True, slots=True)
class CreatePaymentCommand:
    merchant_id: UUID
    idempotency_key: str
    amount: Decimal
    currency: str
    network: Network
    callback_url: str


class PaymentService:
    SUPPORTED_ASSETS = {
        Network.ETHEREUM: frozenset({"USDT", "USDC", "ETH"}),
        Network.BSC: frozenset({"USDT", "BNB"}),
        Network.POLYGON: frozenset({"USDT", "USDC"}),
        Network.TRON: frozenset({"USDT", "TRX"}),
    }

    def __init__(
        self,
        *,
        repository: PaymentRepository,
        providers: Mapping[Network, BlockchainProvider],
        events: EventPublisher,
        payment_base_url: str,
        lifetime: timedelta = timedelta(minutes=30),
        confirmation_regression_alert: timedelta = timedelta(minutes=10),
        clock: Callable[[], datetime] = _utcnow,
    ) -> None:
        self.repository = repository
        self.providers = providers
        self.events = events
        self.payment_base_url = payment_base_url.rstrip("/")
        self.lifetime = lifetime
        self.confirmation_regression_alert = confirmation_regression_alert
        self._clock = clock
        # (network, tx_hash) -> when lower readings started / were last alerted.
        self._lower_reading_since: dict[tuple[Network, str], datetime] = {}
        self._lower_reading_alerted_at: dict[tuple[Network, str], datetime] = {}

    async def create(self, command: CreatePaymentCommand) -> PaymentIntent:
        if command.currency.upper() not in self.SUPPORTED_ASSETS.get(
            command.network, frozenset()
        ):
            raise ValueError(
                f"{command.currency.upper()} is not supported on {command.network.value}"
            )
        existing = await self.repository.find_by_idempotency(
            command.merchant_id, command.idempotency_key
        )
        if existing is not None:
            same_request = (
                existing.amount == command.amount
                and existing.currency == command.currency.upper()
                and existing.network is command.network
                and existing.callback_url == command.callback_url
            )
            if not same_request:
                raise ValueError("idempotency key was used for a different request")
            return existing
        provider = self.providers.get(command.network)
        if provider is None:
            raise ValueError(f"unsupported network: {command.network}")
        now = datetime.now(UTC)
        payment_id = uuid4()
        target = await provider.create_payment_target(payment_id)
        payment = PaymentIntent.create(
            payment_id=payment_id,
            merchant_id=command.merchant_id,
            idempotency_key=command.idempotency_key,
            amount=command.amount,
            currency=command.currency,
            network=command.network,
            wallet_address=target.address,
            callback_url=command.callback_url,
            now=now,
            expires_at=now + self.lifetime,
        )
        await self.repository.save(payment)
        await self.events.publish(
            ApplicationEvent(
                id=uuid4(),
                aggregate_id=payment.id,
                event_type="payment.created",
                payload={"payment_id": str(payment.id), "network": payment.network.value},
                occurred_at=now,
            )
        )
        return payment

    async def get(self, payment_id: UUID, merchant_id: UUID) -> PaymentIntent:
        payment = await self.repository.get(payment_id)
        if payment is None or payment.merchant_id != merchant_id:
            raise PaymentNotFound(str(payment_id))
        return payment

    async def observe_transaction(self, transaction: BlockchainTransaction) -> PaymentIntent:
        duplicate = await self.repository.find_by_transaction(
            transaction.network, transaction.tx_hash
        )
        if duplicate is not None and _is_recorded_transfer(duplicate, transaction):
            return duplicate  # a rescan of a transfer already matched
        # Other transfers in an already matched transaction (an exchange batch
        # paying several addresses) are looked up like any other transfer.
        payment = await self.repository.find_by_target(
            transaction.network, transaction.to_address
        )
        if payment is None:
            raise PaymentNotFound("no payment for transaction target")
        if duplicate is not None and duplicate.id != payment.id:
            # Only one payment can hold a (network, tx_hash), so this transfer
            # cannot be credited automatically; record it instead of dropping it.
            await self._reject_transfer(
                payment,
                transaction,
                reason="shared_transaction",
                detail=f"transaction already credited to payment {duplicate.id}",
            )
        waiting = payment.status is PaymentStatus.WAITING_PAYMENT
        if not waiting:
            # Late or second payment to a known deposit address: matching is
            # unchanged, but the funds must not go unnoticed.
            await self._reject_transfer(
                payment,
                transaction,
                reason="payment_not_waiting",
                detail=f"payment is {payment.status.value}",
            )
        provider = self.providers[transaction.network]
        if not await provider.validate_transaction(transaction):
            await self._reject_transfer(
                payment,
                transaction,
                reason="transaction_failed",
                detail="provider rejected transaction",
            )
        try:
            payment.detect_transaction(
                transaction, required_confirmations=provider.required_confirmations
            )
        except InvalidPaymentTransition as exc:
            await self._reject_transfer(
                payment, transaction, reason="payment_not_waiting", detail=str(exc)
            )
        except ValueError as exc:
            await self._reject_transfer(
                payment,
                transaction,
                reason=_mismatch_reason(payment, transaction),
                detail=str(exc),
            )
        await self.repository.save(payment)
        await self.events.publish(
            ApplicationEvent(
                id=uuid4(),
                aggregate_id=payment.id,
                event_type="payment.transaction_detected",
                payload={"payment_id": str(payment.id), "tx_hash": transaction.tx_hash},
                occurred_at=transaction.observed_at,
            )
        )
        if payment.status is PaymentStatus.PAID:
            await self._publish_paid(payment)
        return payment

    async def update_confirmations(
        self, network: Network, tx_hash: str, confirmations: int
    ) -> PaymentIntent:
        payment = await self.repository.find_by_transaction(network, tx_hash)
        if payment is None:
            raise PaymentNotFound(tx_hash)
        provider = self.providers[network]
        key = (network, tx_hash)
        if (
            payment.status is PaymentStatus.CONFIRMING
            and payment.transaction is not None
            and confirmations < payment.transaction.confirmations
        ):
            self._note_lower_reading(payment, key, confirmations)
            return payment
        self._lower_reading_since.pop(key, None)
        self._lower_reading_alerted_at.pop(key, None)
        became_paid = payment.update_confirmations(
            confirmations,
            required_confirmations=provider.required_confirmations,
            now=datetime.now(UTC),
        )
        await self.repository.save(payment)
        await self.events.publish(
            ApplicationEvent(
                id=uuid4(),
                aggregate_id=payment.id,
                event_type="payment.confirmations_updated",
                payload={
                    "payment_id": str(payment.id),
                    "tx_hash": tx_hash,
                    "confirmations": confirmations,
                },
                occurred_at=payment.updated_at,
            )
        )
        if became_paid:
            await self._publish_paid(payment)
        return payment

    def _note_lower_reading(
        self, payment: PaymentIntent, key: tuple[Network, str], confirmations: int
    ) -> None:
        """
        Ignore a lower confirmation reading, but not forever.

        Load-balanced backends disagree on the head for a few seconds. A lower
        reading (0 means the transaction was not found) that lasts longer than
        ``confirmation_regression_alert`` means the transaction may have been
        dropped or reorged out, and the payment would wait in CONFIRMING.
        """
        assert payment.transaction is not None
        network, tx_hash = key
        now = self._clock()
        since = self._lower_reading_since.setdefault(key, now)
        lasted = now - since
        last_alert = self._lower_reading_alerted_at.get(key)
        if lasted >= self.confirmation_regression_alert and (
            last_alert is None or now - last_alert >= self.confirmation_regression_alert
        ):
            self._lower_reading_alerted_at[key] = now
            logging.error(
                "%s transaction %s for payment %s has read %s confirmations "
                "(stored %s) for %ss; it may have been dropped or reorged out. "
                "The payment stays CONFIRMING.",
                network.value,
                tx_hash,
                payment.id,
                confirmations,
                payment.transaction.confirmations,
                round(lasted.total_seconds()),
            )
            return
        logging.info(
            "Ignoring lower %s confirmation reading for %s: %s < %s "
            "(RPC backends disagree on the head)",
            network.value,
            tx_hash,
            confirmations,
            payment.transaction.confirmations,
        )

    async def expire(
        self,
        now: datetime | None = None,
        *,
        network: Network | None = None,
        scanned_through: datetime | None = None,
        limit: int = 100,
    ) -> int:
        """
        Expire unpaid intents whose ``expires_at`` has passed.

        ``scanned_through`` is the timestamp of the newest block the watcher has
        fully scanned on ``network``. Only intents that expired before it are
        touched, so a payment mined in time but scanned late (RPC outage,
        watcher lag) is still matched instead of hitting an expired intent.
        """
        current = now or datetime.now(UTC)
        cutoff = current if scanned_through is None else min(current, scanned_through)
        candidates = await self.repository.find_expirable(
            cutoff, network=network, limit=limit
        )
        expired = 0
        for payment in candidates:
            if payment.expire(current):
                await self.repository.save(payment)
                await self.events.publish(
                    ApplicationEvent(
                        id=uuid4(),
                        aggregate_id=payment.id,
                        event_type="payment.expired",
                        payload={"payment_id": str(payment.id)},
                        occurred_at=current,
                    )
                )
                expired += 1
        return expired

    async def _reject_transfer(
        self,
        payment: PaymentIntent,
        transaction: BlockchainTransaction,
        *,
        reason: str,
        detail: str,
    ) -> NoReturn:
        """Record a transfer that cannot settle ``payment``, then raise."""
        # Stable per transfer and payment, so a rescan does not duplicate it.
        # transaction.id only covers (network, tx_hash, currency); the address
        # and amount keep two transfers of one transaction apart.
        event_key = (
            f"transfer_rejected:{transaction.id}:{transaction.to_address.lower()}:"
            f"{transaction.amount}:{payment.id}"
        )
        await self.events.publish(
            ApplicationEvent(
                id=uuid5(NAMESPACE_URL, event_key),
                aggregate_id=payment.id,
                event_type="payment.transfer_rejected",
                payload={
                    "payment_id": str(payment.id),
                    "payment_status": payment.status.value,
                    "reason": reason,
                    "detail": detail,
                    "network": transaction.network.value,
                    "tx_hash": transaction.tx_hash,
                    "block_number": transaction.block_number,
                    "from_address": transaction.from_address,
                    "to_address": transaction.to_address,
                    "amount": str(transaction.amount),
                    "currency": transaction.currency,
                    "expected_amount": str(payment.amount),
                    "expected_currency": payment.currency,
                },
                occurred_at=transaction.observed_at,
            )
        )
        raise TransferRejected(
            reason=reason, detail=detail, payment=payment, transaction=transaction
        )

    async def _publish_paid(self, payment: PaymentIntent) -> None:
        assert payment.transaction is not None
        await self.events.publish(
            ApplicationEvent(
                id=uuid4(),
                aggregate_id=payment.id,
                event_type="payment.paid",
                payload={
                    "id": f"pay_{payment.id.hex}",
                    "status": "paid",
                    "network": payment.network.value,
                    "tx_hash": payment.transaction.tx_hash,
                    "callback_url": payment.callback_url,
                },
                occurred_at=payment.updated_at,
            )
        )
        await self.events.publish(
            ApplicationEvent(
                id=uuid4(),
                aggregate_id=payment.id,
                event_type="accounting.payment_received",
                payload={
                    "payment_id": str(payment.id),
                    "merchant_id": str(payment.merchant_id),
                    "amount": str(payment.amount),
                    "currency": payment.currency,
                    "network": payment.network.value,
                    "tx_hash": payment.transaction.tx_hash,
                },
                occurred_at=payment.updated_at,
            )
        )
