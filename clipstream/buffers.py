"""The two directions of a stream: what is still to be sent, what to be read.

Plain bookkeeping without I/O: `Connection` calls these with its lock held, apart from
`Source.take`."""

from __future__ import annotations

import threading
from typing import Optional

from .frame import F_DATA, F_FIN
from .segment import Segment, Source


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


class SendBuffer:
    """The segments made from the bytes of ``source``.

    At most one segment is in flight (``current``); the next one may be built
    ahead of time so it is ready when the ACK arrives. Not if ``late``: then its
    bytes are chosen as late as possible."""

    def __init__(self, mtu: int, raw_max: int, source: Source, max_delay: float) -> None:
        self.source = source
        self.late = False
        self._mtu = mtu
        self._raw_max = raw_max
        self._max_delay = max_delay      # how long to hold back a tiny segment
        self._waiting_since: Optional[float] = None  # when source last became non-empty
        self.filling = False             # bytes are being taken for a segment
        self.current: Optional[Segment] = None  # in flight
        self._next: Optional[Segment] = None    # built ahead of time
        self._unacked = 0                # first unacked segment
        self.next_seq = 0                # next seq to assign
        self.closing = False             # no more data will be added
        self._fin_seq: Optional[int] = None
        self.peer_hold = False           # the peer asked us to pause
        self.bytes_acked = 0             # app bytes confirmed by the peer

    @property
    def has_unsent(self) -> bool:
        return self._next is not None or self._fin_seq is None and self.source.waiting > 0

    @property
    def has_undelivered(self) -> bool:
        """True if app bytes are queued or not yet acknowledged."""
        return self.has_unsent or (
            self.current is not None and bool(self.current.flags & F_DATA))

    @property
    def fin_acked(self) -> bool:
        return self._fin_seq is not None and self._unacked > self._fin_seq

    def data_added(self, now: float) -> None:
        """There is something, or more, in the source."""
        if self._waiting_since is None:
            self._waiting_since = now

    def segment_due(self, ahead: bool, now: float, hurry: bool = False) -> bool:
        """Should the next segment be built now? Then answer with `add_segment`, without
        data if the source has none: that is for a bare FIN.

        ``ahead`` selects between building the segment to send now and the one
        after it. ``hurry`` if a frame is about to be written anyway."""
        self.promote()
        self.filling = self._is_due(ahead, now, hurry)
        return self.filling

    def _is_due(self, ahead: bool, now: float, hurry: bool) -> bool:
        if (self._next is not None or self._fin_seq is not None
                or (self.current is not None) != ahead):
            return False
        n = self.source.waiting
        if not n:
            return self.closing
        if self.late and (ahead or self.peer_hold):
            return False
        # Building early freezes the segment's size, so only do it once
        # it can't grow any more. Otherwise give a trickling writer one
        # poll interval to fill up more than a tiny frame.
        full = n >= self._raw_max or self.closing
        if ahead or full:
            return full
        since = now if self._waiting_since is None else self._waiting_since
        return hurry or n >= self._mtu or now - since >= self._max_delay

    def add_segment(self, used: int, payload: bytes, flags: int,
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
            flags |= F_FIN
            self._fin_seq = self.next_seq
        self._next = Segment(self.next_seq, flags, payload, used)
        self.next_seq += 1
        self.promote()
        return fin

    def promote(self) -> None:
        """Put the prepared segment in flight if the window is open."""
        if (self.current is None and self._next is not None
                and not (self.peer_hold and self._next.flags & F_DATA)):
            self.current, self._next = self._next, None

    def acknowledge(self, ack: int) -> Optional[Segment]:
        """Handle a cumulative ACK -> the segment it newly confirms, if any."""
        cur = self.current
        if cur is None or ack != cur.seq + 1:
            return None
        self._unacked = ack
        self.bytes_acked += cur.raw_len
        self.current = None
        return cur


class ReceiveBuffer:
    """Received bytes the app hasn't read yet."""

    def __init__(self, limit: int) -> None:
        self._limit = max(1, limit)
        self.unread = bytearray()
        self.next_seq = 0                # next segment index we expect
        self.eof = False                 # peer's FIN reached in order
        self.told_hold = False           # we asked the peer to pause

    @property
    def is_full(self) -> bool:
        return len(self.unread) >= self._limit

    @property
    def refuses_data(self) -> bool:
        """True if the peer goes on sending although it was asked to pause. A segment that
        was sent before that is welcome."""
        return self.told_hold and self.is_full

    def accept(self, data: Optional[bytes], fin: bool) -> None:
        """Add the segment with number ``next_seq``."""
        if data:
            self.unread += data
        self.next_seq += 1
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
