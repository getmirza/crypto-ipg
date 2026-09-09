# API Contracts


## Rates


GET /api/crypto/v1/rates


Public snapshot of the IPG FX book. USD is the pivot. `COIN` is the
configured list-price unit (default 1 coin = 0.01 USD). IRR is rial;
IRT is toman (1 IRT = 10 IRR). USDTIRT comes from Nobitex; BNB/ETH/TRX/POL
come from Binance. Optional `RATE_*` env overrides skip the matching feed.


GET /api/crypto/v1/rates/quote?from=USD&to=BNB&amount=0.10


Returns `amount_out` to charge in `to`. Shop should use this instead of
fetching Nobitex itself.


## Create Payment


POST /v1/payments


Request:


{
 "amount":100,
 "currency":"USDT",
 "callback_url":"https://merchant.com/callback"
}


Response:


{
 "id":"pay_xxx",
 "payment_url":"https://crypto-ipg/pay/pay_xxx"
}



## Callback


POST merchant callback URL


Payload:


{
"id":"pay_xxx",
"status":"paid",
"network":"TRON",
"tx_hash":"xxx"
}



## Rules

- Callbacks must be signed.
- Callbacks must be retryable.
- Callback handling must be idempotent.
