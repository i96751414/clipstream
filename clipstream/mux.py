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
from typing import Optional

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
SEND_BUFFER = 256 * 1024     # of each stream
MAX_URGENT = 16 * MAX_STREAMS  # chunks other than data. Only a peer that floods us with
                             # requests can cause that many: then we stop reading

MIN_QUEUED = 128 * 1024      # see _Pacer
MAX_QUEUED = 8 * 1024 * 1024
READ_SIZE = 256 * 1024
POLL = 0.005                 # to see that the peer has acknowledged something
MAX_WAIT = 0.25              # Windows holds back Ctrl+C until a lock wait returns


class StreamError(ConnectionError):
    """The stream was refused or reset, or the connection under it was lost. ``code`` is
    what the peer gave to `Stream.reset`, else 0."""

    def __init__(self, reason: str, code: int = 0):
        super().__init__(reason)
        self.code = code


class Stream:
    """One stream of a :class:`Mux`. ``target`` is what it was opened for. Methods may be
    called from any thread, and raise `StreamError` once the stream has failed."""

    def __init__(self, mux: Mux, ours: bool, number: int, target: bytes):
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
        self._credit = MIN_WINDOW    # what we may still send
        self._closing = False        # no more data will be added
        self._end_sent = False
        self._scheduled = False      # waiting for its turn
        self._moved = 0.0            # when some was sent, or added to nothing

    # -- for the side that accepts --------------------------------------------
    def confirm(self):
        """Tell the peer that the stream is open. Do it before sending anything. No error
        if the peer is gone but had ended the stream before: it can still be read."""
        with self._cond:
            if self._dropped or not self._ended:
                self._check()
            if self._error is None:
                self._mux._urgent_chunk(self, OPENED)

    # -- for the side that opens ----------------------------------------------
    def wait_opened(self, timeout: Optional[float] = None):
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
    def send(self, data: bytes, timeout: Optional[float] = None):
        """Queue ``data``, blocking while the peer doesn't keep up. For a timeout see
        `Connection.send`."""
        deadline = None if timeout is None else time.monotonic() + timeout
        with memoryview(data).cast("B") as mv, self._cond:
            off = 0
            while off < len(mv):
                left = None if deadline is None else deadline - time.monotonic()
                if not _wait(self._cond, lambda: self._error or self._closing
                             or len(self._unsent) < SEND_BUFFER, left):
                    timed_out = ConnectionTimeout("send timed out (backpressure)")
                    timed_out.sent = off
                    raise timed_out
                self._check()
                if self._closing:
                    raise StreamError("send side already closed")
                if not self._unsent:
                    self._moved = time.monotonic()
                piece = mv[off:off + SEND_BUFFER - len(self._unsent)]
                self._unsent += piece
                off += len(piece)
                self._mux._schedule(self)

    def send_eof(self):
        """End our side of the stream, without waiting. Receiving still works."""
        with self._cond:
            self._check()
            self._closing = True
            self._cond.notify_all()
            self._mux._schedule(self)

    def recv(self, n: int = 65536, timeout: Optional[float] = None) -> bytes:
        """Up to ``n`` bytes; ``b""`` only if the peer has ended the stream."""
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

    def flush(self, patience: float = 0.0):
        """Wait until what was sent, and the end if it was, is on its way, or the stream has
        failed. Give up if the peer makes no room for more for ``patience`` seconds. `reset`
        drops what isn't on its way."""
        start = time.monotonic()
        with self._cond:
            _wait(self._cond, lambda: self._error or not self._has_work and (
                not self._unsent
                or time.monotonic() - max(start, self._moved) >= patience), None)

    def wait_ended(self):
        """Wait until both sides have ended the stream. That doesn't prove that the peer's
        app has read all of it; only an answer from it does."""
        with self._cond:
            _wait(self._cond, lambda: self._finished or self._error, None)
            if not self._finished:
                self._check()

    def reset(self, reason: str, code: int = 0):
        """Drop the stream, with what hasn't been read, and tell the peer why, unless it is
        over already. Also to refuse it. ``code``: 0 to 255."""
        with self._cond:
            if not self._finished and self._error is None:
                self._mux._reset(self, reason, code)
            if self._unread:
                self._unread.clear()
                self._dropped = True
                self._error = self._error or StreamError(reason, code)
                self._mux._release(self)

    # -- lock held ------------------------------------------------------------
    @property
    def _finished(self) -> bool:
        return self._ended and self._end_sent

    @property
    def _has_work(self) -> bool:
        if self._unsent:
            return self._credit > 0
        return self._closing and not self._end_sent and self._error is None

    def _check(self):
        if self._error is not None:
            raise StreamError(str(self._error), self._error.code)

    def _fail(self, error: StreamError):
        if self._error is None and not self._finished:
            self._error = error
            self._unsent.clear()
            self._cond.notify_all()


class _Pacer:
    """How much to have queued in the connection, which sends in order: so whatever is
    queued delays everything after it.

    Enough is what fills the next frame at the time the last one is acknowledged. Only
    acknowledgements tell how much that is, as it depends on the MTU and on how well the
    data compresses: if one covers all that was queued when its frame was made, there was
    room for more. That only says something if we would have queued more."""

    def __init__(self):
        self.limit = MIN_QUEUED
        self._sent = 0
        self._acked = 0
        self._sent_then = 0          # at the last acknowledgement
        self._held_back = False      # by the limit, since then

    def sent(self, n: int):
        self._sent += n

    def room(self, acked: int) -> int:
        """-> how much to add now, or <= 0; ``acked``: in total, by the peer"""
        if acked != self._acked:
            if acked < self._sent_then:
                # The frame on its way, the next one, and some to notice if that has room.
                frame = acked - self._acked
                self.limit = max(MIN_QUEUED, min(5 * frame // 2, MAX_QUEUED))
            elif self._held_back:
                self.limit = min(2 * self.limit, MAX_QUEUED)
            self._acked, self._sent_then = acked, self._sent
            self._held_back = False
        room = self.limit - (self._sent - acked)
        self._held_back = self._held_back or room <= 0
        return room


class Mux:
    """Streams over ``conn``, which must be connected and not be used for anything else.
    The other side needs a `Mux` as well.

    Leaving a ``with`` block calls `close`, or aborts the connection after an exception.
    Closing ``conn`` itself is up to the caller."""

    def __init__(self, conn: Connection):
        self._conn = conn
        self._lock = threading.RLock()
        self._changed = threading.Condition(self._lock)  # state, or a stream to accept
        self._work = threading.Condition(self._lock)     # something to write, or room for it
        self._ready = False                       # got the peer's HELLO
        self._closing = False                     # by us
        self._over = False
        self._error: Optional[ConnectionError] = None

        self._streams: dict[tuple[bool, int], Stream] = {}
        self._last = {True: 0, False: 0}          # number of the newest: ours, theirs
        self._incoming: collections.deque[Stream] = collections.deque()  # not accepted yet
        self._urgent: collections.deque[bytes] = collections.deque()
        self._turns: collections.deque[Stream] = collections.deque()     # with data to send
        self._pacer = _Pacer()
        self._extra = 0                           # sum of what windows are over MIN_WINDOW
        self._cut_short = False                   # the peer closed before we had sent all

        self._writer = threading.Thread(target=self._run, args=(self._write_loop,),
                                        name="clipstream-mux-write", daemon=True)
        self._reader = threading.Thread(target=self._run, args=(self._read_loop,),
                                        name="clipstream-mux-read", daemon=True)
        self._writer.start()
        self._reader.start()

    # -- public API -----------------------------------------------------------
    def wait_ready(self):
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
            _wait(self._work, lambda: len(self._urgent) < MAX_URGENT or self._over, None)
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

    def close(self):
        """End the connection's stream, once all that was sent on streams we ended is on
        its way. Raises if the peer has closed before that. Streams that either side hasn't
        ended yet are reset."""
        with self._lock:
            self._closing = True
            for s in list(self._streams.values()):
                if not s._closing:
                    self._reset(s, "closed", 0)
            self._work.notify_all()
        while self._writer.is_alive():
            self._writer.join(MAX_WAIT)
        with self._lock:
            self._check()
            if self._cut_short:
                raise ConnectionError("the peer closed before all data was sent")
            self._finish(None)

    def abort(self, reason: str):
        """Drop everything, with the connection, and tell the peer why."""
        with self._lock:
            self._finish(ConnectionError(f"connection aborted: {reason}"))
        self._conn.abort(reason)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None:
            self.close()
        else:
            self.abort(exc_type.__name__)

    # -- lock held ------------------------------------------------------------
    def _check(self):
        if self._error is not None:
            raise ConnectionError(str(self._error))

    def _count(self, ours: bool) -> int:
        return sum(key[0] == ours for key in self._streams)

    def _finish(self, error: Optional[ConnectionError]):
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
        self._changed.notify_all()
        self._work.notify_all()

    def _urgent_chunk(self, s: Stream, kind: int, payload: bytes = b""):
        self._urgent.append(_chunk(s, kind, payload))
        self._work.notify_all()

    def _schedule(self, s: Stream):
        """Give ``s`` a turn if it has something to send."""
        if s._has_work and not s._scheduled:
            s._scheduled = True
            self._turns.append(s)
            self._work.notify_all()

    def _update_window(self, s: Stream):
        """Let the peer send more once a good part of what it may send has been read."""
        if s._limit - s._window - len(s._unread) < s._limit // 4:
            return
        if s._limit < MAX_WINDOW and self._extra + s._limit <= EXTRA_WINDOW:
            self._extra += s._limit
            s._limit *= 2
        more = s._limit - s._window - len(s._unread)
        s._window += more
        self._urgent_chunk(s, WINDOW_UPDATE, struct.pack(">I", more))

    def _forget(self, s: Stream):
        self._streams.pop(s._key, None)
        self._release(s)

    def _release(self, s: Stream):
        """Let others have the larger window of ``s`` if it is over and nothing is left."""
        if s._key not in self._streams and not s._unread:
            self._extra -= s._limit - MIN_WINDOW
            s._limit = MIN_WINDOW

    def _reset(self, s: Stream, reason: str, code: int):
        payload = bytes([code]) + reason.encode("utf-8", "replace")[:MAX_REASON]
        self._urgent_chunk(s, RESET, payload)
        self._drop(s, StreamError(reason, code))

    def _drop(self, s: Stream, error: StreamError):
        s._fail(error)
        self._forget(s)
        if s in self._incoming:
            self._incoming.remove(s)
        self._work.notify_all()  # `close` may have waited for it

    def _drop_if_finished(self, s: Stream):
        if s._finished:
            self._forget(s)
            s._cond.notify_all()

    # -- threads --------------------------------------------------------------
    def _run(self, loop):
        try:
            loop()
        except Exception as e:  # surfaced to callers
            error = e if isinstance(e, ConnectionError) else ConnectionError(
                f"{type(e).__name__}: {e}")
            with self._lock:
                self._finish(error)
            self._conn.abort(str(e))  # no-op if the connection caused it

    def _write_loop(self):
        self._conn.send(HELLO)
        with self._lock:
            self._pacer.sent(len(HELLO))
        while (batch := self._next_batch()) is not None:
            self._conn.send(batch)
        if self._error is None:
            self._conn.send_eof()

    def _next_batch(self) -> Optional[bytes]:
        """Wait until there is something to send and room for it -> chunks, or None at the
        end. They are chosen last, so that new data doesn't have to wait behind old."""
        with self._lock:
            while not (self._urgent or self._turns):
                if self._over or self._closing and all(
                        s._end_sent for s in self._streams.values()):
                    return None
                self._work.wait()
            while (room := self._pacer.room(self._conn.bytes_acked)) <= 0 and not self._over:
                self._conn.wait_sent(0)  # raises if the connection is lost. The reader may
                self._work.wait(POLL)    # not notice that while it waits for us
            if self._over:
                return None

            parts = list(self._urgent)
            self._urgent.clear()
            size = sum(map(len, parts))
            while self._turns and size < room:
                s = self._turns.popleft()
                s._scheduled = False
                for chunk in self._take_turn(s):
                    parts.append(chunk)
                    size += len(chunk)
                self._schedule(s)
            self._pacer.sent(size)
            self._work.notify_all()  # room for more urgent ones
            return b"".join(parts)

    def _take_turn(self, s: Stream) -> list[bytes]:
        """The next data of ``s``, and its end if that is all."""
        chunks = []
        wanted = min(len(s._unsent), MAX_CHUNK)
        n = min(wanted, s._credit)
        if n:
            chunks.append(_chunk(s, DATA, bytes(s._unsent[:n])))
            del s._unsent[:n]
            s._credit -= n
            if n == wanted:  # else the peer could make us wait for ever, with room for a byte
                s._moved = time.monotonic()  # at a time
            s._cond.notify_all()
        if s._has_work and not s._unsent:
            chunks.append(_chunk(s, END))
            s._end_sent = True
            s._cond.notify_all()
            self._drop_if_finished(s)
        return chunks

    def _read_loop(self):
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

    def _read_hello(self):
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
    def _on_chunk(self, kind: int, number: int, payload: bytes):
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

    def _on_open(self, ours: bool, number: int, target: bytes):
        if ours or number != self._last[False] + 1 or len(target) > MAX_TARGET:
            raise ConnectionError("invalid data: bad request for a stream")
        _wait(self._work, lambda: len(self._urgent) < MAX_URGENT or self._over, None)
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


def _wait(cond: threading.Condition, pred, timeout: Optional[float]) -> bool:
    end = None if timeout is None else time.monotonic() + timeout
    while not cond.wait_for(pred, MAX_WAIT if end is None else
                            max(0.0, min(end - time.monotonic(), MAX_WAIT))):
        if end is not None and time.monotonic() >= end:
            return False
    return True
