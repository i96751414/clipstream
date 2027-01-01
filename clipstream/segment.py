"""Segments: the numbered pieces a stream is cut into, and their compression."""

from __future__ import annotations

import zlib
from typing import Optional, Protocol

from .frame import MAX_SEGMENTS, unpack_segments

MIN_MTU = 128
MAX_MTU = 64 * 1024 * 1024
SEGMENT = 64 * 1024          # bytes, compressed. A frame holds as many as its size allows, and
                             # can't be smaller. As text, one has 88 KB, which even the Cloud
                             # Clipboard of Windows takes
PER_FRAME = 4                # segments that don't have that many bytes
MAX_FULL = MAX_SEGMENTS // 2  # segments in a frame if all are full. There may be some that aren't
MAX_RAW = (4 * 1024 * 1024 + 65536) // PER_FRAME  # most uncompressed data we pack in one. So a
                             # frame holds a bit more than the largest window of a `Mux` stream,
                             # for the headers of its chunks: or they are left over, and get a
                             # frame for them
CHUNK = 64 * 1024            # compressed at a time
PROBE = 4 * 1024             # ... at first, if the last segment couldn't be compressed
RAW_FACTOR = 20              # ... and at most this many times the MTU
MAX_INFLATE = MAX_MTU + MAX_RAW  # most the segments of a received frame may decompress to. A
                             # frame is full with the first, but its last segment may go over it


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


class LateSource(Source, Protocol):
    """One that chooses the bytes only when a frame is made, and knows better than the
    connection what is urgent."""

    def reply_wait(self, now: float) -> float:
        """How many seconds to hold back the ACK of what has just been read, as there may be
        more of an answer to it. See `AckDelay`. Asked like `waiting`."""

    def hurried(self, now: float) -> bool:
        """Whether something small was taken lately that had to wait for our frames, as there was
        also a lot of other data. Then these had better not be large. Called like `take`."""


class Segment:
    __slots__ = ("seq", "payload", "packed", "raw_len", "fin")

    def __init__(self, seq: int, payload: bytes, packed: bool, raw_len: int, fin: bool) -> None:
        self.seq = seq
        self.payload = payload
        self.packed = packed         # the payload is compressed
        self.raw_len = raw_len
        self.fin = fin               # the last one of the stream


class SegmentPacker:
    """Fills segments of at most ``mtu`` payload bytes each."""

    def __init__(self, mtu: int, compress: bool = True) -> None:
        self.mtu = mtu
        self.compress = compress
        self._first = CHUNK
        self._untried = 0            # bytes to go until we try again,
        self._pause = 0              # and after the next segment that can't be
        self.raw_max = max(mtu, min(MAX_RAW, mtu * RAW_FACTOR))

    def pack(self, source: Source, frame: int = 0) -> tuple[int, bytes, bool]:
        """Fill a segment with bytes from ``source``, and leave those that don't fit there
        -> (used, payload, compressed?).

        A round trip costs about the same however full a frame is, so the MTU
        limits the *compressed* size. Flushing after each chunk tells us exactly
        how much room is left; the next chunk is sized to fit even if it turns
        out to be incompressible.

        ``frame`` is the size of a frame. Trying to compress takes longer than all the rest,
        so if a full segment couldn't be, we try less often, at least once per frame. Not never
        until then, as there may be something else behind it."""
        raw: list[bytes] = []
        used = 0
        tries = self.compress and self._untried < self.mtu
        hopeless = False
        if tries:
            z = zlib.compressobj(6)
            parts: list[bytes] = []
            size = 0
            while True:
                room = self.mtu - size - 32
                chunk = min(CHUNK if parts else self._first, room - room // 1024,
                            self.raw_max - used)
                if chunk <= 0 or chunk < min(max(64, self.mtu // 32), CHUNK, source.waiting):
                    break
                if not (data := source.take(chunk)):
                    break
                raw.append(data)
                used += len(data)
                part = z.compress(data) + z.flush(zlib.Z_SYNC_FLUSH)
                if not parts and len(part) > 0.97 * len(data):
                    self._first = PROBE
                    hopeless = len(data) == chunk  # a few bytes say nothing about the rest
                    break
                self._first, self._pause = CHUNK, 0
                parts.append(part)
                size += len(part)
                if len(data) < chunk:
                    break  # it was empty. If a little comes all the time, don't wait for it
            if parts:
                payload = b"".join(parts) + z.flush()
                if used > self.mtu or len(payload) < used:
                    return used, payload, True
        if used < self.mtu:
            raw.append(source.take(self.mtu - used))
            used += len(raw[-1])
        if not tries:
            self._untried -= used
        elif hopeless and used == self.mtu:
            self._untried = min(self._pause, frame - used)
            self._pause = min(max(2 * self._pause, self.mtu), frame)
        return used, b"".join(raw), False


def unpack(payload: bytes, skip: int = 0) -> Optional[list[bytes]]:
    """The data of each segment in a received frame but the first ``skip``, or None if one is
    invalid."""
    segments = unpack_segments(payload)
    if segments is None:
        return None
    out, room = [], MAX_INFLATE
    for packed, part in segments[skip:]:
        data = _inflate(part, room) if packed else bytes(part)
        if data is None or len(data) > room:
            return None
        out.append(data)
        room -= len(data)
    return out


def _inflate(part: memoryview, room: int) -> Optional[bytes]:
    z = zlib.decompressobj()
    try:
        data = z.decompress(part, room + 1)
    except zlib.error:
        return None
    return data if z.eof and len(data) <= room else None
