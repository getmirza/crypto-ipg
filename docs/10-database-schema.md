# MongoDB Schema

MongoDB is the system of record and Beanie documents inherit from
`fastapi_mongo_base.models.BaseEntity`. All collections therefore include
`uid`, `created_at`, `updated_at`, `is_deleted`, and optional `meta_data`.

## `merchants`

Stores merchant name, unique `api_key_hash`, encrypted callback secret, and
activation status. Raw API keys and plaintext callback secrets are never stored.

Indexes: unique `uid`; unique `api_key_hash`.

## `payment_intents`

Stores `merchant_id`, `idempotency_key`, Decimal `amount`, `currency`, `network`,
immutable `wallet_address`, `status`, `callback_url`, and `expires_at`.

The matching blockchain transaction is embedded as `transaction`. The complete,
append-only audit history is embedded as `transitions`, so payment state and its
audit trail are updated as one aggregate.

Indexes:

- unique (`merchant_id`, `idempotency_key`)
- unique (`network`, `wallet_address`)
- unique sparse (`transaction.network`, `transaction.tx_hash`)
- (`merchant_id`, `created_at`)
- (`status`, `expires_at`)

## `outbox_events`

Stores aggregate/event identity, payload, publish state, retry count,
`next_attempt_at`, and last error.

Index: (`published_at`, `next_attempt_at`).

## `callback_deliveries`

Stores the stable callback request ID, unique `event_id`, payment, destination,
payload, delivery status, attempts, next retry, HTTP result, error, and delivery
timestamp.

Indexes: unique `event_id`; (`status`, `next_attempt_at`).
