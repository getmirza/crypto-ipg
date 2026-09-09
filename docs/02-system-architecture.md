# System Architecture

## Overview

Crypto IPG is a payment orchestration service.

Merchant applications communicate only with Crypto IPG.

Blockchain complexity is hidden behind chain providers.


## Components

- Payment Core
- Blockchain Providers
- Transaction Watchers
- Pricing Service
- Callback Dispatcher
- Accounting Integration


## Architecture

Merchant

        |
        |
Crypto IPG API

        |
        |
Payment Core

        |
+----------------+
| Chain Providers|
+----------------+

Ethereum
BSC
Polygon
TRON
TON
Bitcoin


## Principles

- Blockchain must not leak into payment domain.
- All external events must be event driven.
- Every payment state transition must be auditable.
