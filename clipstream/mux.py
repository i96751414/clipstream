"""Many independent byte streams over one :class:`Connection`.

Either side opens streams, and the other accepts or refuses them. Each has its own end,
errors and flow control, so one that fails or isn't read doesn't affect the rest.

On the connection, each side first sends `HELLO`, and then chunks: a header and up to
`MAX_CHUNK` bytes. The header holds the type, the stream's number and the length. Each
side numbers the streams it opens from 1; `BY_SENDER` in the type tells whose number it is.

=========  ==============================================================
OPEN       a new stream; the payload says what for, which is up to the app
OPENED     the other side has accepted it. Data may be sent before that
DATA
END        no more data from this side
RESET      the stream has failed or was refused: a code and the reason
WINDOW     this many more bytes may be sent
=========  ==============================================================

What the peer sends is untrusted. Its streams are limited in number, and so is the data that
waits to be read: to `MIN_WINDOW` for each stream, and `EXTRA_WINDOW` more in total, for those
that are being read. (Streams that are over still count for the latter, until they have been
read to the end or reset.) Anything invalid ends the connection.
"""

from __future__ import annotations

import collections
import struct
import threading
import time
from collections.abc import Callable
from types import TracebackType
from typing import Optional, Self

from .stream import Connection, ConnectionError, ConnectionTimeout

HELLO = b"CSMUX\x01"         # the last byte is the version
HELLO_TIMEOUT = 30.0
HEADER = struct.Struct(">BIH")
OPEN, OPENED, DATA, END, RESET, WINDOW_UPDATE = range(1, 7)
BY_SENDER = 0x80

MAX_STREAMS = 256            # that each side may have open
MAX_CHUNK = 16 * 1024        # small, as streams take turns
MAX_TARGET = 1024
MAX_REASON = 500
MIN_WINDOW = 256 * 1024      # unread bytes of a stream after which its sender must wait.
MAX_WINDOW = 4 * 1024 * 1024  # This grows as the app reads them, for the sake of speed,
EXTRA_WINDOW = 64 * 1024 * 1024  # but by no more than this for all streams together
MIN_BUFFER = 256 * 1024      # of each stream, for what it sends. This grows if one frame takes
MAX_BUFFER = 4 * 1024 * 1024  # all of it and there would have been more,
EXTRA_BUFFER = 64 * 1024 * 1024  # but by no more than this for all streams together
MAX_URGENT = 16 * MAX_STREAMS  # chunks other than data. Only a peer that floods us with
                             # requests can cause that many: then we stop reading

READ_SIZE = 256 * 1024
MIN_PIECE = 256              # of a stream's data, though it may not all fit in a frame
MAX_WAIT = 0.25              # Windows holds back Ctrl+C until a lock wait returns


class StreamError(ConnectionError):
    """The stream was refused or reset, or the connection under it was lost. ``code`` is
    what the peer gave to `Stream.reset`, else 0."""

    def __init__(self, reason: str, code: int = 0) -> None:
        super().__init__(reason)
        self.code = code


class Stream:
    """One stream of a :class:`Mux`. ``target`` is what it was opened for. Methods may be
    called from any thread, and raise `StreamError` once the stream has failed."""

    def __init__(self, mux: Mux, ours: bool, number: int, target: bytes) -> None:
        self.target = target
        self._mux = mux
        self._key = (ours, number)
        self._cond = threading.Condition(mux._lock)
        self._error: Optional[StreamError] = None
        self._opened = False

        self._unread = bytearray()
        self._limit = MIN_WINDOW     # of what may be unread or on its way
        self._window = MIN_WINDOW    # what the peer may still send
        self._ended = False          # by the peer
        self._dropped = False        # by our app, which may not have read everything

        self._unsent = bytearray()
        self._capacity = MIN_BUFFER  # of that
        self._crowded = False        # it has been full since it was last empty
        self._offered = 0            # what the mux counts as waiting
        self._credit = MIN_WINDOW    # what we may still send
        self._closing = False        # no more data will be added
        self._resetting = False      # the same, but without a proper end
        self._end_sent = False
        self._scheduled = False      # waiting for its turn
        self._moved = 0.0            # when some was sent, or added to nothing

    # -- for the side that accepts --------------------------------------------
    def confirm(self) -> None:
        """Tell the peer that the stream is open. Do it before sending anything. No error
        if the peer is gone but had ended the stream before: it can still be read."""
        with self._cond:
            if self._dropped or not self._ended:
                self._check()
            if self._error is None:
                self._mux._urgent_chunk(self, OPENED)

    # -- for the side that opens ----------------------------------------------
    def wait_opened(self, timeout: Optional[float] = None) -> None:
        """Wait until the peer has accepted the stream. Not needed for sending."""
        with self._cond:
            if not _wait(self._cond, lambda: self._opened or self._error, timeout):
                raise ConnectionTimeout("no answer to the request to open a stream")
            if not self._opened:  # else there may be data to read, even if it has failed since
                self._check()

    @property
    def opened(self) -> bool:
        """The peer has accepted it."""
        return self._opened

    @property
    def failed(self) -> bool:
        """It was refused or reset by either side, or the connection was lost."""
        return self._error is not None

    # -- for both -------------------------------------------------------------
    def send(self, data: bytes, timeout: Optional[float] = None) -> None:
        """Queue ``data``, blocking while the peer doesn't keep up. For a timeout see
        `Connection.send`."""
        deadline = None if timeout is None else time.monotonic() + timeout
        with memoryview(data).cast("B") as mv, self._cond:
            off = 0
            while off < len(mv):
                left = None if deadline is None else deadline - time.monotonic()
                if not _wait(self._cond, lambda: self._error or self._closing or self._resetting
                             or len(self._unsent) < self._capacity, left):
                    timed_out = ConnectionTimeout("send timed out (backpressure)")
                    timed_out.sent = off
                    raise timed_out
                self._check()
                if self._closing or self._resetting:
                    raise StreamError("send side already closed")
                if not self._unsent:
                    self._moved = time.monotonic()
                piece = mv[off:off + self._capacity - len(self._unsent)]
                self._unsent += piece
                off += len(piece)
                self._crowded = self._crowded or len(self._unsent) >= self._capacity
                self._mux._schedule(self)

    def send_eof(self) -> None:
        """End our side of the stream, without waiting. Receiving still works."""
        with self._cond:
            self._check()
            if self._resetting:
                raise StreamError("send side already closed")
            self._closing = True
            self._cond.notify_all()
            self._mux._schedule(self)

    def recv(self, n: int = 65536, timeout: Optional[float] = None) -> bytes:
        """Up to ``n`` bytes; ``b""`` only if the peer has ended the stream, or ``n`` is 0."""
        if n < 0:
            raise ValueError("n must not be negative")
        if n == 0:
            return b""
        with self._cond:
            if not _wait(self._cond, lambda: self._unread or self._ended or self._error,
                         timeout):
                raise ConnectionTimeout("recv timed out")
            if not self._unread:
                if self._dropped or not self._ended:
                    self._check()
                return b""
            out = bytes(self._unread[:n])
            del self._unread[:n]
            if not self._ended and self._error is None:
                self._mux._update_window(self)
            self._mux._release(self)
            return out

    @property
    def last_progress(self) -> float:
        """When some data was last sent, or now if more is only waiting for its turn, and not
        for the peer to make room."""
        with self._cond:
            return time.monotonic() if self._has_work else self._moved

    def wait_ended(self) -> None:
        """Wait until both sides have ended the stream. That doesn't prove that the peer's
        app has read all of it; only an answer from it does."""
        with self._cond:
            _wait(self._cond, lambda: self._finished or self._error, None)
            if not self._finished:
                self._check()

    def reset(self, reason: str, code: int = 0, patience: Optional[float] = None) -> None:
        """Drop the stream, with what hasn't been read, and tell the peer why, unless it is
        over already. Also to refuse it. ``code``: 0 to 255.

        What was sent may not arrive any more. With ``patience`` it goes first, so that the
        peer can read all of it before it gets the error. This waits for that, but gives up
        if the peer makes no room for more for so many seconds."""
        with self._cond:
            if patience is not None:
                self._resetting = True
                self._cond.notify_all()
                self._wait_taken(patience)
            if not self._finished and self._error is None:
                self._mux._reset(self, reason, code)
            if self._unread:
                self._unread.clear()
                self._dropped = True
                self._error = self._error or StreamError(reason, code)
                self._mux._release(self)

    # -- lock held ------------------------------------------------------------
    def _wait_taken(self, patience: float) -> None:
        """Wait until what was sent, and the end if it was, is on its way, or the stream has
        failed, or the peer has made no room for more for ``patience`` seconds."""
        start = time.monotonic()
        _wait(self._cond, lambda: self._error or not self._has_work and (
            not self._unsent
            or time.monotonic() - max(start, self._moved) >= patience), None)

    @property
    def _finished(self) -> bool:
        return self._ended and self._end_sent

    @property
    def _has_work(self) -> bool:
        if self._unsent:
            return self._credit > 0
        return self._closing and not self._end_sent and self._error is None

    @property
    def _sendable(self) -> int:
        """Bytes that may be sent now; at least 1 if there is work."""
        return min(len(self._unsent), self._credit) or int(self._has_work)

    def _check(self) -> None:
        if self._error is not None:
            raise StreamError(str(self._error), self._error.code)

    def _fail(self, error: StreamError) -> None:
        if self._error is None and not self._finished:
            self._error = error
            self._unsent.clear()
            self._cond.notify_all()


class Mux:
    """Streams over ``conn``, which must be connected and not be used for anything else.
    The other side needs a `Mux` as well.

    The connection sends in order, so whatever it has been given delays everything after it.
    That is why it isn't given anything: it takes what it can send, at the time it makes a
    frame (see `take`). The mux only has to say that there is something.

    Leaving a ``with`` block calls `close`, or aborts the connection after an exception.
    Closing ``conn`` itself is up to the caller."""

    def __init__(self, conn: Connection) -> None:
        self._conn = conn
        self._lock = threading.RLock()
        self._changed = threading.Condition(self._lock)  # state, or a stream to accept
        self._taken = threading.Condition(self._lock)    # something that was to be sent
        self._ready = False                       # got the peer's HELLO
        self._closing = False                     # by us
        self._over = False
        self._error: Optional[ConnectionError] = None

        self._streams: dict[tuple[bool, int], Stream] = {}
        self._last = {True: 0, False: 0}          # number of the newest: ours, theirs
        self._incoming: collections.deque[Stream] = collections.deque()  # not accepted yet
        self._partial = bytearray(HELLO)          # rest of what didn't fit in a frame
        self._urgent: collections.deque[bytes] = collections.deque()
        self._urgent_size = 0
        self._turns: collections.deque[Stream] = collections.deque()     # with data to send
        self._offered = 0                         # sum of what the streams could send
        self._waiting = 0                         # that, and what is in the first two
        self._extra = 0                           # sum of what windows are over MIN_WINDOW
        self._extra_buffer = 0                    # ... and buffers over MIN_BUFFER
        self._cut_short = False                   # the peer closed before we had sent all

        self._reader = threading.Thread(target=self._read, name="clipstream-mux", daemon=True)
        self._count_waiting()
        conn.send_from(self)
        self._reader.start()

    # -- public API -----------------------------------------------------------
    def wait_ready(self) -> None:
        """Wait until the peer has shown that it is a `Mux` too. Raises if it isn't. Not
        needed before opening streams."""
        with self._lock:
            _wait(self._changed, lambda: self._ready or self._over, None)
            self._check()

    def open(self, target: bytes) -> Stream:
        """Ask the peer for a new stream, without waiting for its answer."""
        if len(target) > MAX_TARGET:
            raise ValueError(f"target must not be longer than {MAX_TARGET} bytes")
        with self._lock:
            _wait(self._taken, lambda: len(self._urgent) < MAX_URGENT or self._over, None)
            self._check()
            if self._over or self._closing:
                raise ConnectionError("connection closed")
            if self._count(ours=True) >= MAX_STREAMS:
                raise StreamError("too many streams")
            self._last[True] += 1
            s = Stream(self, True, self._last[True], bytes(target))
            self._streams[s._key] = s
            self._urgent_chunk(s, OPEN, s.target)
            return s

    def accept(self, timeout: Optional[float] = None) -> Optional[Stream]:
        """The next stream the peer has opened, or None if there are no more, as the peer has
        closed its `Mux`, or we ours. Answer with `Stream.confirm` or `Stream.reset`."""
        with self._lock:
            if not _wait(self._changed, lambda: self._incoming or self._over, timeout):
                raise ConnectionTimeout("no stream to accept")
            self._check()
            return self._incoming.popleft() if self._incoming else None

    def close(self) -> None:
        """End the connection's stream, once all that was sent on streams we ended is on
        its way. Raises if the peer has closed before that. Streams that either side hasn't
        ended yet are reset."""
        with self._lock:
            self._closing = True
            for s in list(self._streams.values()):
                if not s._closing:
                    self._reset(s, "closed", 0)
            _wait(self._taken, lambda: self._over or not self._waiting and all(
                s._end_sent for s in self._streams.values()), None)
            self._check()
            if self._cut_short:
                raise ConnectionError("the peer closed before all data was sent")
            self._finish(None)
        self._conn.send_eof()

    def abort(self, reason: str) -> None:
        """Drop everything, with the connection, and tell the peer why."""
        with self._lock:
            self._finish(ConnectionError(f"connection aborted: {reason}"))
        self._conn.abort(reason)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException],
                 tb: Optional[TracebackType]) -> None:
        if exc_type is None:
            self.close()
        else:
            self.abort(exc_type.__name__)

    # -- lock held ------------------------------------------------------------
    def _check(self) -> None:
        if self._error is not None:
            raise ConnectionError(str(self._error))

    def _count(self, ours: bool) -> int:
        return sum(key[0] == ours for key in self._streams)

    def _finish(self, error: Optional[ConnectionError]) -> None:
        """The connection is over; ``error`` is None if properly so."""
        if self._over:
            return
        self._over, self._error = True, error
        self._cut_short = any(s._closing and not s._end_sent for s in self._streams.values())
        for s in self._streams.values():
            s._fail(StreamError(str(error or "connection closed")))
        for s in list(self._streams.values()):
            self._forget(s)
        # Without an error, `accept` still returns those the peer had opened, as some may be
        # complete.
        self._turns.clear()
        self._urgent.clear()
        self._urgent_size = 0
        self._count_waiting()
        self._changed.notify_all()
        self._taken.notify_all()

    def _count_waiting(self) -> None:
        self._waiting = len(self._partial) + self._urgent_size + self._offered

    def _offer(self, s: Stream) -> None:
        """Count what ``s`` could send now, and give it a turn if that is something."""
        self._offered += s._sendable - s._offered
        s._offered = s._sendable
        if s._offered and not s._scheduled:
            s._scheduled = True
            self._turns.append(s)

    def _urgent_chunk(self, s: Stream, kind: int, payload: bytes = b"") -> None:
        if not self._over:
            chunk = _chunk(s, kind, payload)
            self._urgent.append(chunk)
            self._urgent_size += len(chunk)
            self._count_waiting()
            self._conn.data_waiting()

    def _schedule(self, s: Stream) -> None:
        """``s`` may have something, or more, to send."""
        self._offer(s)
        self._count_waiting()
        if s._offered:
            self._conn.data_waiting()

    def _update_window(self, s: Stream) -> None:
        """Let the peer send more once a good part of what it may send has been read."""
        if s._limit - s._window - len(s._unread) < s._limit // 4:
            return
        if s._limit < MAX_WINDOW and self._extra + s._limit <= EXTRA_WINDOW:
            self._extra += s._limit
            s._limit *= 2
        more = s._limit - s._window - len(s._unread)
        s._window += more
        self._urgent_chunk(s, WINDOW_UPDATE, struct.pack(">I", more))

    def _forget(self, s: Stream) -> None:
        self._streams.pop(s._key, None)
        self._release(s)
        self._offer(s)
        self._count_waiting()
        self._extra_buffer -= s._capacity - MIN_BUFFER
        s._capacity = MIN_BUFFER

    def _release(self, s: Stream) -> None:
        """Let others have the larger window of ``s`` if it is over and nothing is left."""
        if s._key not in self._streams and not s._unread:
            self._extra -= s._limit - MIN_WINDOW
            s._limit = MIN_WINDOW

    def _reset(self, s: Stream, reason: str, code: int) -> None:
        payload = bytes([code]) + reason.encode("utf-8", "replace")[:MAX_REASON]
        self._urgent_chunk(s, RESET, payload)
        self._drop(s, StreamError(reason, code))

    def _drop(self, s: Stream, error: StreamError) -> None:
        s._fail(error)
        self._forget(s)
        if s in self._incoming:
            self._incoming.remove(s)
        self._taken.notify_all()  # `close` may have waited for it

    def _drop_if_finished(self, s: Stream) -> None:
        if s._finished:
            self._forget(s)
            s._cond.notify_all()

    # -- for the connection ---------------------------------------------------
    @property
    def waiting(self) -> int:
        return self._waiting

    def take(self, n: int) -> bytes:
        """Chunks to go in the frame that is being made, up to ``n`` bytes. What doesn't fit
        of the last one goes first in the next."""
        with self._lock:
            out, self._partial = self._partial, bytearray()
            while len(out) < n:
                if self._urgent:
                    chunk = self._urgent.popleft()
                    self._urgent_size -= len(chunk)
                    out += chunk
                elif self._turns:
                    s = self._turns.popleft()
                    s._scheduled = False
                    for chunk in self._take_turn(s, n - len(out)):
                        out += chunk
                    self._offer(s)
                else:
                    break
            self._partial = out[n:]
            self._count_waiting()
            self._taken.notify_all()
            return bytes(out[:n])

    def _take_turn(self, s: Stream, room: int) -> list[bytes]:
        """The next data of ``s``, and its end if that is all."""
        chunks = []
        wanted = min(len(s._unsent), MAX_CHUNK, max(room - HEADER.size, MIN_PIECE))
        n = min(wanted, s._credit)
        if n:
            chunks.append(_chunk(s, DATA, bytes(s._unsent[:n])))
            del s._unsent[:n]
            s._credit -= n
            if n == wanted:  # else the peer could make us wait for ever, with room for a byte
                s._moved = time.monotonic()  # at a time
            if s._crowded and not s._unsent:
                self._enlarge(s)
                s._crowded = False
            s._cond.notify_all()
        if s._has_work and not s._unsent:
            chunks.append(_chunk(s, END))
            s._end_sent = True
            s._cond.notify_all()
            self._drop_if_finished(s)
        return chunks

    def _enlarge(self, s: Stream) -> None:
        if s._capacity < MAX_BUFFER and self._extra_buffer + s._capacity <= EXTRA_BUFFER:
            self._extra_buffer += s._capacity
            s._capacity *= 2

    # -- the thread -----------------------------------------------------------
    def _read(self) -> None:
        try:
            self._read_all()
        except Exception as e:  # noqa: BLE001 - surfaced to callers
            error = e if isinstance(e, ConnectionError) else ConnectionError(
                f"{type(e).__name__}: {e}")
            with self._lock:
                self._finish(error)
            self._conn.abort(str(e))  # no-op if the connection caused it

    def _read_all(self) -> None:
        self._read_hello()
        buf = bytearray()
        while data := self._conn.recv(READ_SIZE):
            buf += data
            off = 0
            with self._lock:
                while len(buf) - off >= HEADER.size:
                    kind, number, length = HEADER.unpack_from(buf, off)
                    if length > MAX_CHUNK:
                        raise ConnectionError("invalid data: chunk too long")
                    start, end = off + HEADER.size, off + HEADER.size + length
                    if end > len(buf):
                        break
                    if not self._over:  # else only wait for the end
                        self._on_chunk(kind, number, bytes(buf[start:end]))
                    off = end
            del buf[:off]
        if buf:
            raise ConnectionError("invalid data: incomplete chunk")
        with self._lock:
            self._finish(None)
        self._conn.send_eof()

    def _read_hello(self) -> None:
        got = b""
        deadline = time.monotonic() + HELLO_TIMEOUT
        while got != HELLO:
            try:
                data = self._conn.recv(len(HELLO) - len(got),
                                       timeout=max(0.0, deadline - time.monotonic()))
            except ConnectionTimeout:
                data = b""
            got += data
            if not data or not HELLO.startswith(got):
                # Both sides show this.
                raise ConnectionError("`clipstream forward` has to run on both sides, in the "
                                      "same version")
        with self._lock:
            self._ready = True
            self._changed.notify_all()

    # -- what the peer sent (lock held) ---------------------------------------
    def _on_chunk(self, kind: int, number: int, payload: bytes) -> None:
        ours = not kind & BY_SENDER
        kind &= ~BY_SENDER
        if kind == OPEN:
            self._on_open(ours, number, payload)
            return
        if not 0 < number <= self._last[ours]:
            raise ConnectionError("invalid data: unknown stream")
        s = self._streams.get((ours, number))
        if s is None:
            return  # over for us, but the peer didn't know yet
        if kind == DATA:
            if s._ended or len(payload) > s._window:
                raise ConnectionError("invalid data: more than allowed")
            s._window -= len(payload)
            s._unread += payload
        elif kind == END:
            s._ended = True
            self._drop_if_finished(s)
        elif kind == OPENED and ours:
            s._opened = True
        elif kind == RESET and payload:
            self._drop(s, StreamError(_printable(payload[1:]), payload[0]))
        elif kind == WINDOW_UPDATE and len(payload) == 4:
            s._credit += int.from_bytes(payload, "big")
            self._schedule(s)
        else:
            raise ConnectionError("invalid data: unknown request")
        s._cond.notify_all()

    def _on_open(self, ours: bool, number: int, target: bytes) -> None:
        if ours or number != self._last[False] + 1 or len(target) > MAX_TARGET:
            raise ConnectionError("invalid data: bad request for a stream")
        while not _wait(self._taken, lambda: len(self._urgent) < MAX_URGENT or self._over,
                        MAX_WAIT):
            self._conn.wait_sent(0)  # raises if it is lost: we don't notice while we wait
        if self._over:
            return
        self._last[False] = number
        s = Stream(self, False, number, target)
        if self._closing or self._count(ours=False) >= MAX_STREAMS:
            self._reset(s, "closed" if self._closing else "too many streams", 0)
            return
        self._streams[s._key] = s
        self._incoming.append(s)
        self._changed.notify_all()


def _chunk(s: Stream, kind: int, payload: bytes = b"") -> bytes:
    ours, number = s._key
    return HEADER.pack(kind | (BY_SENDER if ours else 0), number, len(payload)) + payload


def _printable(text: bytes) -> str:
    """Text from the peer, safe to show."""
    return "".join(c if c.isprintable() else "?"
                   for c in text[:MAX_REASON].decode("utf-8", "replace"))


def _wait(cond: threading.Condition, pred: Callable[[], object],
          timeout: Optional[float]) -> bool:
    end = None if timeout is None else time.monotonic() + timeout
    while not cond.wait_for(pred, MAX_WAIT if end is None else
                            max(0.0, min(end - time.monotonic(), MAX_WAIT))):
        if end is not None and time.monotonic() >= end:
            return False
    return True
