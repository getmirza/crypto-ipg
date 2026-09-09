from app.infrastructure.mongodb import (
    CallbackDeliveryDocument,
    MerchantDocument,
    OutboxDocument,
    PaymentDocument,
)
from fastapi_mongo_base.db.mongo import discover_beanie_document_models


def test_fastapi_mongo_base_collections_are_named_explicitly() -> None:
    assert PaymentDocument.Settings.name == "payment_intents"
    assert MerchantDocument.Settings.name == "merchants"
    assert OutboxDocument.Settings.name == "outbox_events"
    assert CallbackDeliveryDocument.Settings.name == "callback_deliveries"


def test_payment_document_has_immutable_target_and_audit_fields() -> None:
    fields = PaymentDocument.model_fields
    assert "wallet_address" in fields
    assert "transitions" in fields
    assert "transaction" in fields


def test_documents_are_discovered_by_fastapi_mongo_base() -> None:
    discovered = discover_beanie_document_models()
    assert PaymentDocument in discovered
    assert MerchantDocument in discovered
