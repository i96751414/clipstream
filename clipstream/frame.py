"""Wire frame for the clipboard stream protocol.

A frame is a small binary packet that is (optionally) encrypted. `encoding` puts
a tag before it, and turns it into what the transport can hold.

Binary layout (big-endian), before optional encryption::

    magic   4s   b'CST1'
    version B    protocol version
    flags   B    bitfield (see F_* constants)
    src     B    role of the sender (0 = active/client, 1 = passive/server)
    session Q    connection id: high half chosen by the active peer, low half
                 by the passive one (0 until its SYN-ACK)
    seq     I    number of the first segment carried here (if F_DATA)
    ack     I    cumulative ack: next segment index expected from the peer
    tx      I    transmission counter, unique per frame a peer writes. It
                 orders frames and makes every retransmission distinct, so
                 clipboard-sync software can't drop it as "unchanged"
    echo    I    ``tx`` of the newest frame received from the peer; gives
                 unambiguous round-trip samples even after retransmissions
    length  I    payload length in bytes
    payload ...  `length` bytes. With F_DATA: one or more segments with consecutive
                 numbers, see `pack_segments`. With F_SYN: what the sender says of
                 itself, see `pack_options`. With F_RST: the reason
    crc     I    crc32 of everything above (magic .. payload)

When a password is used the whole packet is encrypted-then-MAC'd (see
`secure.Cipher`); the MAC is verified before anything inside is looked at.
"""

from __future__ import annotations

import struct
import zlib
from collections.abc import Iterable
from typing import Optional, Protocol

from .encoding import Encoding, RAW, VERSION, unwrap, wrap

MAGIC = b"CST1"

# Flag bits.
F_SYN = 0x01   # handshake (payload: options)
F_ACK = 0x02   # the `ack` field is meaningful (set on all but the first SYN)
F_FIN = 0x04   # the last segment here is the final one in the sender's stream
F_RST = 0x08   # abort the connection (payload: optional UTF-8 reason)
F_DATA = 0x10  # the frame carries segments (payload + seq)
F_HUNG = 0x20  # reading one of your frames hung: see `FrameSpacing`
F_PING = 0x40  # please answer with any frame (keepalive / window probe)
F_HOLD = 0x80  # sender's receive buffer is full: don't send it new data

# magic, ver, flags, src, session, seq, ack, tx, echo, length
_HEADER = struct.Struct(">4sBBBQIIIII")
_CRC = struct.Struct(">I")

# Options that a peer gives in the handshake. One that is unknown is ignored, so a new one
# breaks nothing, and a peer may give none.
OPT_SERVICE = 1  # what its app is: see `Connection`
OPT_YIELD = 2    # how many seconds (a double) it leaves other content on the clipboard alone
_OPTION = struct.Struct(">BH")  # number, length

# Before the bytes of each segment: 1 if they are zlib-compressed, else 0; and how many.
_SEGMENT = struct.Struct(">BI")
MAX_SEGMENTS = 2048  # in a frame. The largest that we send has half as many

ROLE_ACTIVE = 0
ROLE_PASSIVE = 1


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


def pack_segments(segments: Iterable[tuple[bool, bytes]]) -> bytes:
    """``segments``: (compressed?, bytes) of each"""
    return b"".join(part for packed, data in segments
                    for part in (_SEGMENT.pack(packed, len(data)), data))


def unpack_segments(payload: bytes) -> Optional[list[tuple[bool, memoryview]]]:
    """The reverse, or None if it is invalid."""
    segments: list[tuple[bool, memoryview]] = []
    off, view = 0, memoryview(payload)
    while off < len(payload):
        if off + _SEGMENT.size > len(payload) or len(segments) == MAX_SEGMENTS:
            return None
        packed, length = _SEGMENT.unpack_from(payload, off)
        off += _SEGMENT.size
        if packed > 1 or off + length > len(payload):
            return None
        segments.append((packed == 1, view[off:off + length]))
        off += length
    return segments or None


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
    def pack(self, cipher: Optional[FrameCipher] = None, encoding: Encoding = RAW) -> bytes:
        body = _HEADER.pack(
            MAGIC, VERSION, self.flags, self.src, self.session,
            self.seq, self.ack, self.tx, self.echo, len(self.payload),
        ) + self.payload
        blob = body + _CRC.pack(zlib.crc32(body))
        if cipher is not None:
            blob = cipher.encrypt(blob)
        return wrap(blob, encoding)

    @classmethod
    def unpack(cls, held: bytes, cipher: Optional[FrameCipher] = None) -> Optional[Frame]:
        blob = unwrap(held)
        if blob is None:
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
            ("DATA", F_DATA), ("PING", F_PING),
            ("HOLD", F_HOLD), ("HUNG", F_HUNG)) if self.flags & b]
        return (f"Frame(src={self.src} sess={self.session:x} seq={self.seq} "
                f"ack={self.ack} tx={self.tx} echo={self.echo} "
                f"len={len(self.payload)} [{'|'.join(bits)}])")
