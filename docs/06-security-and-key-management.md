# Security


## Private Keys


Never store private keys in:

- Database
- Source code
- Environment variables


Use:

- Vault
- KMS
- HSM


## Wallet Management

- Address mapping must be immutable.
- Transactions must be verified on-chain.


## Callback Security

Every callback contains:

- timestamp
- payload signature
- request id
