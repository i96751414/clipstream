"""Segments: the numbered pieces a stream is cut into, and their compression."""

from __future__ import annotations

import zlib
from typing import Optional

from .frame import F_DATA, F_ZLIB

MIN_MTU = 128
MAX_MTU = 64 * 1024 * 1024
MAX_RAW = 4 * 1024 * 1024    # most uncompressed data we pack in one segment
RAW_FACTOR = 16              # ... and at most this many times the MTU
MAX_INFLATE = MAX_MTU        # most a received segment may decompress to


class Segment:
    __slots__ = ("seq", "flags", "payload", "raw_len", "first_tx", "first_at")

    def __init__(self, seq: int, flags: int, payload: bytes, raw_len: int):
        self.seq = seq
        self.flags = flags
        self.payload = payload
        self.raw_len = raw_len
        self.first_tx = 0  # tx of the first frame that carried it; 0 = unsent
        self.first_at = 0.0  # when that was built


class SegmentPacker:
    """Fills segments of at most ``mtu`` payload bytes."""

    def __init__(self, mtu: int, compress: bool = True):
        self.mtu = mtu
        self.compress = compress
        self.raw_max = max(mtu, min(MAX_RAW, mtu * RAW_FACTOR))

    def pack(self, raw: bytes) -> tuple[int, bytes, int]:
        """Pack as much of ``raw`` as fits in one MTU -> (used, payload, flags).

        A round trip costs about the same however full the frame is, so the MTU
        limits the *compressed* size. Flushing after each chunk tells us exactly
        how much room is left; the next chunk is sized to fit even if it turns
        out to be incompressible."""
        plain = min(len(raw), self.mtu)
        if self.compress:
            z = zlib.compressobj(6)
            parts, size, used = [], 0, 0
            while used < len(raw):
                room = self.mtu - size - 32
                chunk = min(65536, room - room // 1024, len(raw) - used)
                if chunk < min(max(64, self.mtu // 32), len(raw) - used):
                    break
                part = z.compress(raw[used:used + chunk]) + z.flush(zlib.Z_SYNC_FLUSH)
                if not used and len(part) > 0.97 * chunk:
                    break  # incompressible
                parts.append(part)
                size += len(part)
                used += chunk
            if used:
                parts.append(z.flush())
                payload = b"".join(parts)
                if len(payload) <= self.mtu and len(payload) < used:
                    return used, payload, F_DATA | F_ZLIB
        return plain, raw[:plain], F_DATA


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
