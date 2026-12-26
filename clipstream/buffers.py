"""The two directions of a stream: what is still to be sent, what to be read.

Plain bookkeeping without I/O or locking: `Connection` calls these with its
lock held."""

from __future__ import annotations

from typing import Optional

from .frame import F_DATA, F_FIN
from .segment import Segment


class SendBuffer:
    """App bytes on their way out, and the segments made from them.

    At most one segment is in flight (``current``); the next one may be built
    ahead of time so it is ready when the ACK arrives."""

    def __init__(self, mtu: int, raw_max: int, capacity: int, max_delay: float):
        self.capacity = capacity
        self._mtu = mtu
        self._raw_max = raw_max
        self._max_delay = max_delay      # how long to hold back a tiny segment
        self._pending = bytearray()      # not yet in a segment
        self._pending_since = 0.0        # when _pending last became non-empty
        self.current: Optional[Segment] = None  # in flight
        self._next: Optional[Segment] = None    # built ahead of time
        self._unacked = 0                # first unacked segment
        self.next_seq = 0                # next seq to assign
        self.closing = False             # no more data will be added
        self._fin_seq: Optional[int] = None
        self.peer_hold = False           # the peer asked us to pause
        self.bytes_acked = 0             # app bytes confirmed by the peer

    @property
    def has_room(self) -> bool:
        return len(self._pending) < self.capacity

    @property
    def has_unsent(self) -> bool:
        return self._next is not None or bool(self._pending)

    @property
    def has_undelivered(self) -> bool:
        """True if app bytes are queued or not yet acknowledged."""
        return self.has_unsent or (
            self.current is not None and bool(self.current.flags & F_DATA))

    @property
    def fin_acked(self) -> bool:
        return self._fin_seq is not None and self._unacked > self._fin_seq

    def add(self, data: memoryview, now: float) -> int:
        """Take as much of ``data`` as there is room for -> bytes taken."""
        take = min(self.capacity - len(self._pending), len(data))
        if not self._pending:
            self._pending_since = now
        self._pending += data[:take]
        return take

    def next_raw(self, ahead: bool, now: float, hurry: bool = False) -> Optional[bytes]:
        """Data for the next segment if one should be built now, else None. An
        empty result asks for a bare FIN. Answer with `add_segment`.

        ``ahead`` selects between building the segment to send now and the one
        after it. ``hurry`` if a frame is about to be written anyway."""
        self.promote()
        if self._next is not None or (self.current is not None) != ahead:
            return None
        n = len(self._pending)
        if n:
            # Building early freezes the segment's size, so only do it once
            # it can't grow any more. Otherwise give a trickling writer one
            # poll interval to fill up more than a tiny frame.
            full = n >= self._raw_max or self.closing
            if ahead and not full:
                return None
            if not (full or hurry or n >= self._mtu
                    or now - self._pending_since >= self._max_delay):
                return None
        elif not self.closing or self._fin_seq is not None:
            return None
        return bytes(self._pending[:self._raw_max])

    def add_segment(self, used: int, payload: bytes, flags: int,
                    fin_apart: bool = False) -> bool:
        """Queue a segment holding the first ``used`` pending bytes. The app may
        have added more since `next_raw`. ``fin_apart`` if our FIN must not go along with
        them, but follow in a segment of its own. -> whether it carries our FIN."""
        del self._pending[:used]
        fin = self.closing and not self._pending and not fin_apart
        if fin:
            flags |= F_FIN
            self._fin_seq = self.next_seq
        self._next = Segment(self.next_seq, flags, payload, used)
        self.next_seq += 1
        self.promote()
        return fin

    def promote(self):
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

    def __init__(self, limit: int):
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

    def accept(self, data: Optional[bytes], fin: bool):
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

    def put_back(self, data: bytearray):
        self.unread[:0] = data

    def reopened(self) -> bool:
        """True once when a paused peer should be told to go on."""
        if self.told_hold and len(self.unread) <= self._limit // 2:
            self.told_hold = False
            return True
        return False
