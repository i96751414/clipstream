"""Segments: the numbered pieces a stream is cut into, and their compression."""

from __future__ import annotations

import zlib
from typing import Optional, Protocol

from .frame import F_DATA, F_ZLIB

MIN_MTU = 128
MAX_MTU = 64 * 1024 * 1024
MAX_RAW = 4 * 1024 * 1024 + 65536  # most uncompressed data we pack in one segment. A bit more
                             # than the largest window of a `Mux` stream, for the headers of
                             # its chunks: or they are left over, and get a frame for them
CHUNK = 64 * 1024            # compressed at a time
RAW_FACTOR = 20              # ... and at most this many times the MTU
MAX_INFLATE = MAX_MTU        # most a received segment may decompress to


class Source(Protocol):
    """Where the bytes to send come from. They are taken only when a frame is made, and as
    many as fit in it once compressed. So nobody has to know beforehand how many that is."""

    @property
    def waiting(self) -> int:
        """How many bytes there are to take, roughly, but 0 only if there are none. Asked
        with the connection's lock held, so it must not wait for another."""

    def take(self, n: int) -> bytes:
        """The next bytes, up to ``n``; none if there are none any more. Called by the
        engine's thread, without the connection's lock."""


class Segment:
    __slots__ = ("seq", "flags", "payload", "raw_len", "first_tx", "first_at")

    def __init__(self, seq: int, flags: int, payload: bytes, raw_len: int) -> None:
        self.seq = seq
        self.flags = flags
        self.payload = payload
        self.raw_len = raw_len
        self.first_tx = 0  # tx of the first frame that carried it; 0 = unsent
        self.first_at = 0.0  # when that was built


class SegmentPacker:
    """Fills segments of at most ``mtu`` payload bytes."""

    def __init__(self, mtu: int, compress: bool = True) -> None:
        self.mtu = mtu
        self.compress = compress
        self.raw_max = max(mtu, min(MAX_RAW, mtu * RAW_FACTOR))

    def pack(self, source: Source) -> tuple[int, bytes, int]:
        """Fill a segment with bytes from ``source``, and leave those that don't fit there
        -> (used, payload, flags).

        A round trip costs about the same however full the frame is, so the MTU
        limits the *compressed* size. Flushing after each chunk tells us exactly
        how much room is left; the next chunk is sized to fit even if it turns
        out to be incompressible."""
        raw: list[bytes] = []
        used = 0
        if self.compress:
            z = zlib.compressobj(6)
            parts: list[bytes] = []
            size = 0
            while True:
                room = self.mtu - size - 32
                chunk = min(CHUNK, room - room // 1024, self.raw_max - used)
                if chunk <= 0 or chunk < min(max(64, self.mtu // 32), CHUNK, source.waiting):
                    break
                if not (data := source.take(chunk)):
                    break
                raw.append(data)
                used += len(data)
                part = z.compress(data) + z.flush(zlib.Z_SYNC_FLUSH)
                if not parts and len(part) > 0.97 * len(data):
                    break  # incompressible
                parts.append(part)
                size += len(part)
                if len(data) < chunk:
                    break  # it was empty. If a little comes all the time, don't wait for it
            if parts:
                payload = b"".join(parts) + z.flush()
                if used > self.mtu or len(payload) < used:
                    return used, payload, F_DATA | F_ZLIB
        if used < self.mtu:
            raw.append(source.take(self.mtu - used))
            used += len(raw[-1])
        return used, b"".join(raw), F_DATA if used else 0


def unpack(payload: bytes, flags: int) -> Optional[bytes]:
    """The data in a received segment, or None if it is invalid."""
    if not flags & F_ZLIB:
        return payload
    z = zlib.decompressobj()
    try:
        data = z.decompress(payload, MAX_INFLATE)
    except zlib.error:
        return None
    return data if z.eof else None
