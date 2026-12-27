"""Optional stdlib-only confidentiality + authentication for frames.

This is a hand-rolled *encrypt-then-MAC* stream cipher:

* key material is derived from the password with PBKDF2-HMAC-SHA256;
* SHAKE-256 over ``key || nonce`` (fixed lengths, 16-byte random nonce per
  frame) produces a keystream that is XORed with the plaintext. One call yields
  the whole keystream, which is ~20x faster than an HMAC counter loop;
* a 16-byte HMAC-SHA256 tag over ``nonce || ciphertext`` authenticates it.

It uses only the standard library, so it adds no dependencies. It has NOT been
independently audited. It is meant to keep casual clipboard snoopers and
accidental cross-talk out, not to withstand a determined attacker. If you need
vetted crypto, drop in `cryptography`'s AES-256-GCM in place of `Cipher`.
"""

from __future__ import annotations

import hashlib
import hmac
import os
from typing import Optional

_SALT = b"clipstream-v3-pbkdf2-salt"
_ITERS = 200_000
_NONCE = 16
_TAG = 16


def _xor(a: bytes, b: bytes) -> bytes:
    # int-based XOR is dramatically faster than a per-byte loop for big frames.
    n = len(a)
    return (int.from_bytes(a, "big") ^ int.from_bytes(b, "big")).to_bytes(n, "big")


class Cipher:
    def __init__(self, password: bytes) -> None:
        if isinstance(password, str):
            password = password.encode("utf-8")
        key = hashlib.pbkdf2_hmac("sha256", password, _SALT, _ITERS, dklen=64)
        self._ek = key[:32]  # encryption (keystream) key
        self._mk = key[32:]  # MAC key

    def _keystream(self, nonce: bytes, n: int) -> bytes:
        return hashlib.shake_256(self._ek + nonce).digest(n)

    def encrypt(self, blob: bytes) -> bytes:
        nonce = os.urandom(_NONCE)
        ct = _xor(blob, self._keystream(nonce, len(blob))) if blob else b""
        tag = hmac.new(self._mk, nonce + ct, hashlib.sha256).digest()[:_TAG]
        return nonce + ct + tag

    def decrypt(self, data: bytes) -> Optional[bytes]:
        if len(data) < _NONCE + _TAG:
            return None
        nonce, ct, tag = data[:_NONCE], data[_NONCE:-_TAG], data[-_TAG:]
        want = hmac.new(self._mk, nonce + ct, hashlib.sha256).digest()[:_TAG]
        if not hmac.compare_digest(tag, want):
            return None
        return _xor(ct, self._keystream(nonce, len(ct))) if ct else b""
