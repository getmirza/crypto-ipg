FROM ghcr.io/astral-sh/uv:python3.13-bookworm-slim AS builder

WORKDIR /service
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-cache

FROM python:3.13-slim AS server

WORKDIR /service
RUN addgroup --system --gid 1000 user \
    && adduser --system --uid 1000 --ingroup user --disabled-password user \
    && mkdir -p /var/lib/crypto-ipg \
    && chown -R user:user /var/lib/crypto-ipg

COPY --from=builder /service/.venv /service/.venv
COPY --chown=user:user . /service/app

ENV PATH="/service/.venv/bin:$PATH"
USER user
EXPOSE 8000

CMD ["uvicorn", "app.bootstrap:app", "--host", "0.0.0.0", "--port", "8000"]
