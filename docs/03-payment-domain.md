# Payment Domain


## PaymentIntent

Represents a merchant payment request.


Fields:

- id
- merchant_id
- amount
- currency
- network
- wallet_address
- status
- expires_at


## Status

CREATED

WAITING_PAYMENT

PAYMENT_DETECTED

CONFIRMING

PAID

EXPIRED

FAILED


## Transaction

Blockchain transaction linked to payment.


Fields:

- tx_hash
- network
- from_address
- to_address
- amount
- confirmations


## Payment Flow

Create Payment

        |

Generate Payment Target

        |

Wait Blockchain Transaction

        |

Validate Transaction

        |

Confirm

        |

Callback Merchant
