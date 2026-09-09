import hashlib
import hmac
from datetime import datetime, timedelta


def callback_signature(secret: str, timestamp: datetime, payload: bytes) -> str:
    signed = str(int(timestamp.timestamp())).encode() + b"." + payload
    return hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()


def retry_delay(attempt: int) -> timedelta:
    if attempt < 1:
        raise ValueError("attempt must be positive")
    return timedelta(seconds=min(2 ** (attempt - 1), 60))
