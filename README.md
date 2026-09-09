# Crypto IPG

Crypto payment orchestration built on `fastapi-mongo-base` and MongoDB for
Ethereum, BSC, Polygon, and Tron. The public API is mounted at
`https://crypto.uln.me/api/crypto/v1`.

## Run locally

```bash
cd app
uv sync
cd ..
cp .env.example .env
docker compose up -d --build
```

## Production deployment

The default image is `ghcr.io/ice-exchange/crypto-ipg`. Copy
`docker-compose.yml` and `.env.example` to the server, create `.env`, then run:

```bash
docker compose pull
docker compose up -d --remove-orphans
docker compose ps
```

By default Compose tracks `ghcr.io/ice-exchange/crypto-ipg:latest`. For a
controlled rollback, `CRYPTO_IPG_IMAGE_REF` can instead be set to a version tag
or pinned directly to a published `@sha256:...` digest.

The container runs as a non-root user with all Linux capabilities dropped, a
read-only root filesystem, `no-new-privileges`, an internal healthcheck, and no
host port. Only Traefik can reach it through the external Docker network.
Secrets remain outside the image and Compose file.

If Vault is enabled, set `VAULT_ADDR`, `VAULT_WALLET_PATH`, and
`VAULT_TOKEN_HOST_FILE=/secure/host/path/vault-token`. The token is mounted
read-only at `/run/secrets/vault-token`. Without Vault, leave the host path at
`/dev/null`; the persistent `wallet-data` volume stores the protected seed.

Use `X-API-Key` on merchant requests and `Idempotency-Key` when creating a
payment. MongoDB persistence uses Beanie models inherited from
`fastapi_mongo_base.models.BaseEntity`. Set `SIMULATION_ENABLED=true` to enable
the fake transaction endpoint. In normal mode, chain workers scan real mainnet
RPC endpoints and allocate a distinct HD wallet address for every payment.

```bash
uv --project app run pytest -q
uv --project app run ruff check app tests
uv --project app run mypy app/app
```

The implementation plan is in `docs/09-implementation-plan.md`; the database
design is in `docs/10-database-schema.md`.

## Wallet custody and Vault

On first startup, the service creates a BIP-39 seed in the Docker volume
`wallet-data` at `/var/lib/crypto-ipg/wallet_mnemonic`. Back this file up
offline before accepting production payments. Losing both the volume and its
backup permanently loses access to funds received by its derived addresses.
Never commit or copy the mnemonic into `.env`.

Vault is optional. Set `VAULT_ADDR`, `VAULT_WALLET_PATH`, and
`VAULT_TOKEN_FILE` to read a `mnemonic` value from a Vault KV v2 secret. Mount
the token file as a Docker secret. When Vault is configured it takes
precedence; if it is unavailable, `VAULT_ALLOW_FILE_FALLBACK=true` permits the
local protected seed file to be used. Set it to `false` for fail-closed
production deployments.

The service currently receives and detects funds at derived addresses. It does
not automatically sweep those balances to a treasury wallet, so gas management
and consolidation are still operational responsibilities.
