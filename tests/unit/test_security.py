from app.infrastructure.secrets import CallbackSecretCipher
from cryptography.fernet import Fernet


def test_callback_secret_is_encrypted_at_rest() -> None:
    cipher = CallbackSecretCipher(Fernet.generate_key())

    encrypted = cipher.encrypt("merchant-secret")

    assert "merchant-secret" not in encrypted
    assert cipher.decrypt(encrypted) == "merchant-secret"
