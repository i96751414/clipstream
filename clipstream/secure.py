"""Optional stdlib-only confidentiality + authentication for frames.

This is a hand-rolled *encrypt-then-MAC* stream cipher:

* key material is derived from the password with scrypt, which takes memory as well as time,
  so that guessing is expensive on special hardware too. Each `Cipher` has a random salt for
  what it encrypts, and puts it before that. So the two ends of a connection use different
  keys, and another connection others again, even with the same password;
* SHAKE-256 over ``key || nonce`` (fixed lengths, 16-byte random nonce per
  frame) produces a keystream that is XORed with the plaintext. One call yields
  the whole keystream, which is ~20x faster than an HMAC counter loop;
* a 16-byte HMAC-SHA256 tag over ``nonce || ciphertext`` authenticates it. The salt needs
  none: with another one, the key is wrong.

    salt (16) | nonce (16) | ciphertext | tag (16)

It uses only the standard library, so it adds no dependencies. It has NOT been
independently audited. It is meant to keep casual clipboard snoopers and
accidental cross-talk out, not to withstand a determined attacker. If you need
vetted crypto, drop in `cryptography`'s AES-256-GCM in place of `Cipher`.
"""

from __future__ import annotations

import functools
import hashlib
import hmac
import os
from typing import Optional

# 32 MiB, and about 0.15 s, for each key
_N, _R, _P = 2 ** 15, 8, 3
_MAX_MEMORY = 64 * 1024 * 1024
_SALT = 16
_NONCE = 16
_TAG = 16
_KEYS = 8  # that we remember. A peer has one, and there may be frames of earlier runs


def _xor(a: bytes, b: bytes) -> bytes:
    # int-based XOR is dramatically faster than a per-byte loop for big frames.
    n = len(a)
    return (int.from_bytes(a, "big") ^ int.from_bytes(b, "big")).to_bytes(n, "big")


class Cipher:
    def __init__(self, password: bytes) -> None:
        if isinstance(password, str):
            password = password.encode("utf-8")
        self._password = password
        self._keys = functools.lru_cache(_KEYS)(self._derive)
        self._salt = os.urandom(_SALT)
        self._keys(self._salt)  # now, and not while the peer waits for a frame

    def _derive(self, salt: bytes) -> tuple[bytes, bytes]:
        """-> the key for encryption (keystream), and the one for authentication"""
        try:
            key = hashlib.scrypt(self._password, salt=salt, n=_N, r=_R, p=_P,
                                 maxmem=_MAX_MEMORY, dklen=64)
        except (AttributeError, ValueError) as e:  # as in some builds, or with FIPS
            raise RuntimeError(f"this Python can't use a password, as it has no scrypt: {e}") from e
        return key[:32], key[32:]

    def encrypt(self, blob: bytes) -> bytes:
        ek, mk = self._keys(self._salt)
        nonce = os.urandom(_NONCE)
        ct = _xor(blob, _keystream(ek, nonce, len(blob))) if blob else b""
        return self._salt + nonce + ct + _tag(mk, nonce + ct)

    def decrypt(self, data: bytes) -> Optional[bytes]:
        if len(data) < _SALT + _NONCE + _TAG:
            return None
        salt, sealed, tag = data[:_SALT], data[_SALT:-_TAG], data[-_TAG:]
        ek, mk = self._keys(salt)
        if not hmac.compare_digest(tag, _tag(mk, sealed)):
            return None
        nonce, ct = sealed[:_NONCE], sealed[_NONCE:]
        return _xor(ct, _keystream(ek, nonce, len(ct))) if ct else b""


def _keystream(key: bytes, nonce: bytes, n: int) -> bytes:
    return hashlib.shake_256(key + nonce).digest(n)


def _tag(key: bytes, sealed: bytes) -> bytes:
    return hmac.new(key, sealed, hashlib.sha256).digest()[:_TAG]
