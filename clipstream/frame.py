"""Wire frame for the clipboard stream protocol.

A frame is a small binary packet that is (optionally) encrypted, then
base64-encoded and prefixed with an ASCII tag so both peers can cheaply
recognise one of their own frames sitting on the clipboard and reject
foreign content (e.g. a human pressing Ctrl+C) without a full decode.
(base64 rather than base85: it is ~40x faster in CPython for ~7% more text.)

Binary layout (big-endian), before optional encryption::

    magic   4s   b'CST3'
    version B    protocol version
    flags   B    bitfield (see F_* constants)
    src     B    role of the sender (0 = active/client, 1 = passive/server)
    session Q    connection id: high half chosen by the active peer, low half
                 by the passive one (0 until its SYN-ACK)
    seq     I    sequence number of the segment carried here (if F_DATA/F_FIN)
    ack     I    cumulative ack: next segment index expected from the peer
    tx      I    transmission counter, unique per frame a peer writes. It
                 orders frames and makes every retransmission distinct text, so
                 clipboard-sync software can't drop it as "unchanged"
    echo    I    ``tx`` of the newest frame received from the peer; gives
                 unambiguous round-trip samples even after retransmissions
    length  I    payload length in bytes
    payload ...  `length` bytes (already zlib-compressed if F_ZLIB). In a frame
                 with F_SYN: what the sender says of itself, see `pack_options`
    crc     I    crc32 of everything above (magic .. payload)

When a password is used the whole packet is encrypted-then-MAC'd (see
`secure.Cipher`); the MAC is verified before anything inside is looked at.
"""

from __future__ import annotations

import base64
import re
import struct
import zlib
from typing import Optional, Protocol

MAGIC = b"CST3"
VERSION = 3
TAG = "CS3:"  # ASCII prefix on the clipboard text; cheap foreign-content reject
_ANY_TAG = re.compile(r"CS\d+:")

# Flag bits.
F_SYN = 0x01   # handshake (payload: options)
F_ACK = 0x02   # the `ack` field is meaningful (set on all but the first SYN)
F_FIN = 0x04   # this segment is the final one in the sender's stream
F_RST = 0x08   # abort the connection (payload: optional UTF-8 reason)
F_DATA = 0x10  # the frame carries a data segment (payload + seq)
F_ZLIB = 0x20  # payload is zlib-compressed
F_PING = 0x40  # please answer with any frame (keepalive / window probe)
F_HOLD = 0x80  # sender's receive buffer is full: don't send it new data

# magic, ver, flags, src, session, seq, ack, tx, echo, length
_HEADER = struct.Struct(">4sBBBQIIIII")
_CRC = struct.Struct(">I")

# Options that a peer gives in the handshake. One that is unknown is ignored, so a new one
# breaks nothing, and a peer that gives none may be an older version.
OPT_SERVICE = 1  # what its app is: see `Connection`
OPT_YIELD = 2    # how many seconds (a double) it leaves other content on the clipboard alone
_OPTION = struct.Struct(">BH")  # number, length

ROLE_ACTIVE = 0
ROLE_PASSIVE = 1


def looks_like_frame(text: str) -> bool:
    """True if ``text`` was written by some clipstream peer, even one we can't
    decode (different password or protocol version)."""
    return bool(text) and _ANY_TAG.match(text) is not None


def pack_options(options: dict[int, bytes]) -> bytes:
    return b"".join(_OPTION.pack(number, len(value)) + value
                    for number, value in options.items())


def unpack_options(payload: bytes) -> dict[int, bytes]:
    options, off = {}, 0
    while off + _OPTION.size <= len(payload):
        number, length = _OPTION.unpack_from(payload, off)
        off += _OPTION.size
        if off + length > len(payload):
            break
        options[number] = payload[off:off + length]
        off += length
    return options


class FrameCipher(Protocol):
    """What we need of `secure.Cipher`."""

    def encrypt(self, blob: bytes) -> bytes: ...

    def decrypt(self, data: bytes) -> Optional[bytes]: ...


class Frame:
    __slots__ = ("flags", "src", "session", "seq", "ack", "tx", "echo", "payload")

    def __init__(self, flags: int = 0, src: int = 0, session: int = 0, seq: int = 0,
                 ack: int = 0, payload: bytes = b"", tx: int = 0, echo: int = 0) -> None:
        self.flags = flags
        self.src = src
        self.session = session
        self.seq = seq
        self.ack = ack
        self.tx = tx
        self.echo = echo
        self.payload = payload

    # -- encoding -----------------------------------------------------------
    def pack(self, cipher: Optional[FrameCipher] = None) -> str:
        body = _HEADER.pack(
            MAGIC, VERSION, self.flags, self.src, self.session,
            self.seq, self.ack, self.tx, self.echo, len(self.payload),
        ) + self.payload
        blob = body + _CRC.pack(zlib.crc32(body))
        if cipher is not None:
            blob = cipher.encrypt(blob)
        return TAG + base64.b64encode(blob).decode("ascii")

    @classmethod
    def unpack(cls, text: str, cipher: Optional[FrameCipher] = None) -> Optional[Frame]:
        if not text or not text.startswith(TAG):
            return None
        try:
            blob = base64.b64decode(text[len(TAG):].rstrip(), validate=True)
        except ValueError:
            return None
        if cipher is not None:
            plain = cipher.decrypt(blob)
            if plain is None:
                return None
            blob = plain
        if len(blob) < _HEADER.size + _CRC.size:
            return None
        body, crc = blob[:-_CRC.size], blob[-_CRC.size:]
        if _CRC.unpack(crc)[0] != zlib.crc32(body):
            return None
        magic, ver, flags, src, session, seq, ack, tx, echo, length = (
            _HEADER.unpack_from(body))
        if magic != MAGIC or ver != VERSION:
            return None
        payload = body[_HEADER.size:]
        if len(payload) != length:
            return None
        return cls(flags, src, session, seq, ack, payload, tx, echo)

    def __repr__(self) -> str:
        bits = [n for n, b in (
            ("SYN", F_SYN), ("ACK", F_ACK), ("FIN", F_FIN), ("RST", F_RST),
            ("DATA", F_DATA), ("ZLIB", F_ZLIB), ("PING", F_PING),
            ("HOLD", F_HOLD)) if self.flags & b]
        return (f"Frame(src={self.src} sess={self.session:x} seq={self.seq} "
                f"ack={self.ack} tx={self.tx} echo={self.echo} "
                f"len={len(self.payload)} [{'|'.join(bits)}])")
