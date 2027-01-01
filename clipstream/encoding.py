"""How a frame's packet is stored, so that what holds it can hold it.

Each `Encoding` starts with a tag that says which one it is, so that a peer can cheaply tell
its own from foreign content (e.g. a human pressing Ctrl+C), without decoding or a password.
After the tag come the packet's length (4 bytes, big-endian) and the packet, encoded::

    CS1:R:   as they are
    CS1:B:   as base64

What we write to decides which one we use: see `FOR`. To read, only the tag counts, as the
peer may write with another: with ``--via``, one side can use a file and the other commands
that get at the same file.

What follows the packet is ignored, as is white space after base64: some tools add a line
end. The packet may end in the same bytes, so without the length we couldn't tell.
(base64 rather than base85: it is ~40x faster in CPython for ~7% more text.)
"""

from __future__ import annotations

import base64
import re
import struct
from collections.abc import Callable
from dataclasses import dataclass
from typing import Optional

from .transport import Holds

VERSION = 1  # of the protocol, and so of all that comes after the tag
TAG = b"CS%d:" % VERSION
_ANY_TAG = re.compile(rb"CS(\d{1,9}):")
_LENGTH = struct.Struct(">I")


@dataclass(frozen=True)
class Encoding:
    tag: bytes
    encode: Callable[[bytes], bytes]
    decode: Callable[[bytes], bytes]  # raises ValueError if it can't be


def _identity(data: bytes) -> bytes:
    return data


RAW = Encoding(TAG + b"R:", encode=_identity, decode=_identity)
BASE64 = Encoding(TAG + b"B:", encode=base64.b64encode,
                  decode=lambda data: base64.b64decode(data.rstrip(), validate=True))

# The one to write with. A peer may still use any of `KNOWN`.
FOR = {Holds.BYTES: RAW, Holds.ASCII: BASE64}
KNOWN = (RAW, BASE64)


def wrap(packet: bytes, encoding: Encoding = RAW) -> bytes:
    """-> what to put in the slot"""
    return encoding.tag + encoding.encode(_LENGTH.pack(len(packet)) + packet)


def unwrap(held: bytes) -> Optional[bytes]:
    """-> the packet, or None if the slot holds something else, or not all of it"""
    for encoding in KNOWN:
        if held.startswith(encoding.tag):
            break
    else:
        return None
    try:
        data = encoding.decode(held[len(encoding.tag):])
    except ValueError:
        return None
    if len(data) < _LENGTH.size:
        return None
    end = _LENGTH.size + _LENGTH.unpack_from(data)[0]
    return data[_LENGTH.size:end] if end <= len(data) else None


def version_of(held: bytes) -> Optional[int]:
    """The protocol version of the clipstream peer that wrote ``held``, even if we can't
    decode it, or None if it is no frame."""
    tag = _ANY_TAG.match(held)
    return int(tag[1]) if tag else None
