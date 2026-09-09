from cryptography.fernet import Fernet


class CallbackSecretCipher:
    """Encrypts callback secrets with key material supplied by KMS/Vault/HSM."""

    def __init__(self, key: bytes) -> None:
        self._fernet = Fernet(key)

    def encrypt(self, secret: str) -> str:
        return self._fernet.encrypt(secret.encode()).decode()

    def decrypt(self, ciphertext: str) -> str:
        return self._fernet.decrypt(ciphertext.encode()).decode()
