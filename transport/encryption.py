from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from cryptography.hazmat.primitives.serialization import (
    Encoding, PublicFormat, PrivateFormat, NoEncryption
)
import os


class PeerSession:
    def __init__(self):
        self._private_key = X25519PrivateKey.generate()
        self.public_key_bytes = self._private_key.public_key().public_bytes(
            Encoding.Raw, PublicFormat.Raw
        )
        self._shared_secret = None
        self._cipher = None

    def derive_shared_secret(self, peer_public_key_bytes: bytes):
        from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PublicKey
        from cryptography.hazmat.primitives.hashes import SHA256
        from cryptography.hazmat.primitives.kdf.hkdf import HKDF

        peer_pub = X25519PublicKey.from_public_bytes(peer_public_key_bytes)
        raw_secret = self._private_key.exchange(peer_pub)

        derived = HKDF(
            algorithm=SHA256(),
            length=32,
            salt=None,
            info=b"syncall-v1"
        ).derive(raw_secret)

        self._cipher = ChaCha20Poly1305(derived)

    def encrypt(self, data: bytes) -> bytes:
        nonce = os.urandom(12)
        return nonce + self._cipher.encrypt(nonce, data, None)

    def decrypt(self, data: bytes) -> bytes:
        nonce, ciphertext = data[:12], data[12:]
        return self._cipher.decrypt(nonce, ciphertext, None)