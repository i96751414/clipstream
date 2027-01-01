"""The two directions of a stream: what is still to be sent, what to be read.

Plain bookkeeping without I/O: `Connection` calls these with its lock held, apart from
`Source.take`."""

from __future__ import annotations

import threading
from collections import deque
from collections.abc import Iterator
from itertools import islice
from typing import Optional

from .segment import PER_FRAME, Segment, Source
from .sizing import SMALL, FrameSize

HURRIED = 0.4                # of the most data in a frame, while something small waits for it


class SendQueue:
    """The `Source` for what the app sends itself. ``lock`` is the connection's."""

    def __init__(self, lock: threading.RLock, capacity: int) -> None:
        self.capacity = capacity
        self._lock = lock
        self._data = bytearray()

    @property
    def waiting(self) -> int:
        return len(self._data)

    @property
    def has_room(self) -> bool:
        return len(self._data) < self.capacity

    def add(self, data: memoryview) -> int:
        """Take as much of ``data`` as there is room for -> bytes taken."""
        n = min(self.capacity - len(self._data), len(data))
        self._data += data[:n]
        return n

    def take(self, n: int) -> bytes:
        with self._lock:
            out = bytes(self._data[:n])
            del self._data[:n]
            return out


class Flight:
    """The segments in our newest frame: the first ``count`` of those that aren't acknowledged."""
    __slots__ = ("count", "payload", "first_tx", "first_at", "timed", "unanswered", "since")

    def __init__(self, count: int, payload: int) -> None:
        self.count = count
        self.payload = payload       # bytes of them
        self.first_tx = 0            # tx of the first frame that carried them; 0 = unsent
        self.first_at = 0.0          # when that was built
        self.timed = False           # the answer tells how long a frame of this size takes
        self.unanswered = 0          # how often there was no answer in time, in a row
        self.since = 0.0             # when the wait for the next one began; 0 = it hasn't yet


class SendBuffer:
    """The segments made from the bytes of ``source``.

    At most one frame is in flight, with one or more segments (``flight``); those of the next
    one may be built ahead of time so they are ready when the ACK arrives. If ``late``, the source
    chooses as late as possible what goes first: then the last one of them is only built after
    the ACK.

    A segment never changes once it has been sent, as the peer may have it although its ACK was
    lost. But a frame can be repeated with fewer of them, if ``size`` has become smaller."""

    def __init__(self, mtu: int, raw_max: int, source: Source, max_delay: float,
                 size: FrameSize) -> None:
        self.source = source
        self.late = False
        self.hurried = False             # something small waits for our frames. So put less data
                                         # in them, as it takes time to compress and unpack it
        self.size = size
        self._mtu = mtu                  # most payload of a segment,
        self._raw_max = raw_max          # and most data
        self._max_delay = max_delay      # how long to hold back a tiny segment
        self._waiting_since: Optional[float] = None  # when source last became non-empty
        self.filling = False             # bytes are being taken for a segment
        self._segments: deque[Segment] = deque()  # not acknowledged yet
        self.flight: Optional[Flight] = None
        self._unacked = 0                # first unacked segment
        self._sent = 0                   # first segment that has never been in a frame
        self.next_seq = 0                # next seq to assign
        self.closing = False             # no more data will be added
        self._fin_seq: Optional[int] = None
        self.peer_hold = False           # the peer asked us to pause
        self.bytes_acked = 0             # app bytes confirmed by the peer

    def _ready(self) -> Iterator[Segment]:
        """The segments for the next frame."""
        return islice(self._segments, self.flight.count if self.flight else 0, None)

    @property
    def has_unsent(self) -> bool:
        return (next(self._ready(), None) is not None
                or self._fin_seq is None and self.source.waiting > 0)

    @property
    def has_undelivered(self) -> bool:
        """True if app bytes are queued or not yet acknowledged."""
        return (self._fin_seq is None and self.source.waiting > 0
                or any(s.raw_len for s in self._segments))

    @property
    def fin_acked(self) -> bool:
        return self._fin_seq is not None and self._unacked > self._fin_seq

    def data_added(self, now: float) -> bool:
        """There is something, or more, in the source -> whether it was empty before."""
        if self._waiting_since is not None:
            return False
        self._waiting_since = now
        return True

    @property
    def can_go(self) -> bool:
        """There is something to send, and nothing in flight that it would have to wait for."""
        return self.flight is None and not self.peer_hold and self.has_unsent

    def held_back(self, now: float) -> float:
        """For how many seconds more a few bytes are held back; 0 if there are none."""
        if self._waiting_since is None or self.flight is not None:
            return 0.0
        return max(0.0, self._waiting_since + self._max_delay - now)

    def segment_due(self, ahead: bool, now: float, hurry: bool = False) -> bool:
        """Should another segment be built now? Then answer with `add_segment`, without
        data if the source has none: that is for a bare FIN.

        ``ahead`` selects between building segments to send now and those for the frame
        after that. ``hurry`` if a frame is about to be written anyway."""
        self.filling = self._is_due(ahead, now, hurry)
        return self.filling

    def _is_due(self, ahead: bool, now: float, hurry: bool) -> bool:
        if self._fin_seq is not None or (self.flight is not None) != ahead:
            return False
        payload = raw = count = 0
        last = self._raw_max
        for s in self._ready():
            payload, raw, count = payload + len(s.payload), raw + s.raw_len, count + 1
            last = s.raw_len
        if self.late and ahead:  # keep room for a segment with what comes until the ACK. It may
            payload, count = payload + self._mtu, count + 1     # have more data than the last
            raw += min(2 * last, self._raw_max)
        limit = self._raw_limit() * (HURRIED if self.hurried else 1)
        if count and (payload + self._mtu > self.size.now or raw >= limit
                      or count >= self._max_count()):
            return False  # the frame is full
        n = self.source.waiting
        if not n:
            return self.closing
        if (self.late or count) and self.peer_hold:
            return False
        # Building early freezes the segment's size, so only do it once
        # it can't grow any more. Otherwise give a trickling writer a
        # moment to fill up more than a tiny frame.
        # A late source with this much gets more while it is taken, so that fills one too.
        full = (n >= self._raw_max or self.closing
                or self.late and ahead and n >= PER_FRAME * self._mtu)
        if ahead or full:
            return full
        since = self._waiting_since  # None: it has waited in the source for as long as it should
        return (hurry or count > 0 or n >= self.size.now or since is None
                or now - since >= self._max_delay)

    def _raw_limit(self) -> int:
        """After how much data a frame is full, however small that gets."""
        return max(self.size.now, PER_FRAME * self._raw_max)

    def _max_count(self) -> int:
        """How many segments a frame has at most. More than if all are full. But if the app adds
        a little all the time, we would go on making tiny ones, and never send the frame."""
        return 2 * max(1, self.size.now // self._mtu)

    def add_segment(self, used: int, payload: bytes, packed: bool,
                    fin_apart: bool = False) -> bool:
        """Queue a segment holding ``used`` bytes that were taken from the source.
        ``fin_apart`` if our FIN must not go along with them, but follow in a segment of
        its own. -> whether it carries our FIN."""
        self.filling = False
        left = self.source.waiting > 0
        if not left:
            self._waiting_since = None
        fin = self.closing and not left and not fin_apart
        if not payload and not fin:
            return False  # what was there has been withdrawn
        if fin:
            self._fin_seq = self.next_seq
        self._segments.append(Segment(self.next_seq, payload, packed, used, fin))
        self.next_seq += 1
        return fin

    def launch(self, fin_apart: bool) -> bool:
        """Put the segments that are ready in flight, as many as fit in a frame, if nothing
        is -> whether it has. ``fin_apart`` if our FIN must not go along with much data."""
        if self.flight is not None:
            return False
        count = self._fitting(len(self._segments), fin_apart)
        if count and not (self.peer_hold and self._segments[0].payload):
            self.flight = Flight(count, self._payload(count))
            self._sent = max(self._sent, self._unacked + count)
            return True
        return False

    def _fitting(self, most: int, fin_apart: bool) -> int:
        """-> how many of the first segments fit in a frame; at least one."""
        payload = raw = 0
        for count, s in enumerate(islice(self._segments, most)):
            payload += len(s.payload)
            if count and (payload > self.size.now or raw >= self._raw_limit()
                          or count >= self._max_count()
                          or s.fin and fin_apart and payload > SMALL):
                return count
            raw += s.raw_len
        return min(most, len(self._segments))

    def _payload(self, count: int) -> int:
        return sum(len(s.payload) for s in islice(self._segments, count))

    def read_hung(self) -> None:
        """See `RetransmitTimer.read_hung`."""
        if self.flight is not None:
            self.flight.timed = False

    def unanswered(self) -> None:
        """The frame in flight hasn't been answered in time. If it may be too large, leave some
        of its segments for later."""
        flight = self.flight
        if flight is None:
            return
        flight.unanswered, flight.since = flight.unanswered + 1, 0.0
        self.size.unanswered(flight.payload, flight.unanswered)
        count = self._fitting(flight.count, False)
        if count < flight.count:
            flight.count, flight.payload, flight.unanswered = count, self._payload(count), 0

    def in_flight(self) -> list[Segment]:
        return list(islice(self._segments, self.flight.count)) if self.flight else []

    def acknowledge(self, ack: int, now: float) -> bool:
        """Handle a cumulative ACK -> True if it is news. It may also be for segments that are
        no longer in flight, if an earlier, larger frame has arrived after all."""
        if not self._unacked < ack <= self._sent:
            return False
        payload = 0
        while self._unacked < ack:
            s = self._segments.popleft()
            self.bytes_acked += s.raw_len
            payload += len(s.payload)
            self._unacked += 1
        flight, self.flight = self.flight, None
        self.size.arrived(payload, now - flight.first_at if flight and flight.timed else None)
        return True


class ReceiveBuffer:
    """Received bytes the app hasn't read yet."""

    def __init__(self, limit: int) -> None:
        self._limit = max(1, limit)
        self.unread = bytearray()
        self.next_seq = 0                # next segment index we expect
        self.eof = False                 # peer's FIN reached in order
        self.told_hold = False           # we asked the peer to pause
        self.awaited = False             # the app has read everything and wants more

    @property
    def is_full(self) -> bool:
        return len(self.unread) >= self._limit

    @property
    def refuses_data(self) -> bool:
        """True if the peer goes on sending although it was asked to pause. A frame that
        was sent before that is welcome."""
        return self.told_hold and self.is_full

    def accept(self, segments: list[bytes], fin: bool) -> None:
        """Add segments, of which the first has number ``next_seq``."""
        self.awaited = False
        for data in segments:
            self.unread += data
        self.next_seq += len(segments)
        if fin:
            self.eof = True

    def take(self, n: Optional[int]) -> bytes:
        if n is None or n >= len(self.unread):
            out = bytes(self.unread)
            self.unread.clear()
        else:
            out = bytes(self.unread[:n])
            del self.unread[:n]
        return out

    def put_back(self, data: bytearray) -> None:
        self.unread[:0] = data

    def reopened(self) -> bool:
        """True once when a paused peer should be told to go on."""
        if self.told_hold and len(self.unread) <= self._limit // 2:
            self.told_hold = False
            return True
        return False
