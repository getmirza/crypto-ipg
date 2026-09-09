# Blockchain Integration


Blockchain integrations must implement common interfaces.


## Provider Interface


create_payment_target()

scan_transactions()

validate_transaction()

get_transaction_status()

estimate_fee()



## Providers


EvmProvider

- Ethereum
- BSC
- Polygon


TronProvider


TonProvider


BitcoinProvider



## Watcher Responsibility

- Listen for new blocks
- Detect incoming payments
- Validate transactions
- Update payment state
- Emit events
