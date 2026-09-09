# Implementation Plan

## Scope and assumptions

The first implementation delivers the phase-one payment orchestration service for
Ethereum, BNB Smart Chain, Polygon, and Tron. Blockchain access is behind a
provider interface; production RPC adapters can be added without changing the
payment domain. The initial runnable service uses deterministic provider targets
and exposes an authenticated simulation endpoint only when explicitly enabled,
so integration and end-to-end behavior can be exercised without private keys.

Merchant authentication uses an API key hash stored in MongoDB. Callback
secrets are encrypted at rest by an application master key; wallet private keys
are never accepted or stored. Amounts use fixed-precision decimal values, and
timestamps are UTC.

## Architecture

- `app/domain`: entities, value objects, state machine, domain errors, events.
- `app/application`: payment, watcher, and callback use cases plus repository,
  provider, event publisher, and clock ports.
- `app/infrastructure`: fastapi-mongo-base/Beanie repositories, provider registry,
  callback signing/delivery, and outbox processing.
- `app/api`: FastAPI routes, authentication, request/response schemas, and
  dependency wiring.
- `tests/unit`: state machine, validation, signatures, retry policy.
- `tests/integration`: API and persistence behavior with fake providers.
- `tests/e2e`: create, detect, confirm, and callback flow.

External side effects are represented by durable outbox documents. Payment state
changes and their audit records are stored together in each payment document.
Workers claim outbox/callback work with row locking, making retries safe across
multiple instances.

## Delivery sequence (TDD)

1. Specify the payment state machine and transaction matching with failing unit
   tests, then implement the domain.
2. Specify payment creation, idempotency, provider selection, and expiry with
   application tests, then implement ports and use cases.
3. Specify transaction detection and confirmation behavior, including duplicate
   observations, then implement watcher orchestration.
4. Specify callback signature, stable request IDs, retry/backoff, and terminal
   behavior, then implement callback delivery.
5. Specify REST contracts and authentication in integration tests, then implement
   FastAPI routes and error mapping.
6. Add fastapi-mongo-base Beanie documents and indexes matching the schema.
7. Add an end-to-end test for create -> detect -> confirm -> callback.
8. Add Docker configuration, environment documentation, health endpoints, and
   run formatting, static analysis, and the complete test suite.

## API surface

- `POST /api/crypto/v1/payments`: create a payment, with `Idempotency-Key`.
- `GET /api/crypto/v1/payments/{payment_id}`: retrieve merchant-owned payment details.
- `POST /api/crypto/v1/internal/transactions`: optional simulation hook for testing.
- `GET /health/live`: process liveness.
- `GET /health/ready`: database readiness.

Creation accepts `amount`, `currency`, `network`, and `callback_url`. Requiring a
network removes ambiguity in target generation while preserving the documented
response fields. The response also includes target details required by a wallet
payment page.

## Definition of done

- Invalid state transitions and mismatched/duplicate transactions are rejected.
- Creation is idempotent per merchant and idempotency key.
- Every transition has an immutable audit record.
- Address mappings cannot be changed after creation.
- Confirmation thresholds are network-specific.
- Paid callbacks are signed, retryable, and delivered at most once successfully.
- No wallet private key is stored by the service.
- Unit, integration, and end-to-end tests pass.
