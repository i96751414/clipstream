"""A reliable, full-duplex byte stream over a single shared clipboard slot.

The clipboard holds exactly one value and every write fully replaces it, so
the medium is inherently half-duplex and single-slot: you can never have more
than one frame "in flight" on the wire. The engine therefore runs a
**per-direction stop-and-wait ARQ** (a window of one frame) and emulates full duplex by
*piggybacking*: every frame carries the sender's unacked segments (if any) and a
cumulative ACK of the other direction. A newer frame is thus always a superset
of the one it overwrites, which is what makes overwriting safe. The exception is a
frame that was too large for the link: it is repeated with fewer segments, and the
others stay queued until those have been acknowledged.

Loss (both peers write at once, a human overwrites the clipboard, a sync tool
skips an update) is repaired by whichever peer is waiting for something: it
retransmits after a timeout derived from the measured round trip, with
exponential backoff and jitter. A duplicate segment always gets its ACK
repeated, since the duplicate means the first ACK was lost.

Threading: one background thread runs the engine and is the only one to touch
the transport. Clipboard access, (de)compression and encoding happen *without*
the lock held, so API calls and their timeouts never wait on a slow clipboard.

`Connection` holds the public API, the thread and the lock. Its parts do the
rest: `Protocol` (the state machine), `SendBuffer` and `ReceiveBuffer` (the two
directions), `RetransmitTimer`, `SegmentPacker` (compression), `FrameSize` and
`FrameLink` (clipboard access).

Every frame read or written is logged to the ``clipstream`` logger, at level DEBUG.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from types import TracebackType
from typing import Optional, Self

from .buffers import ReceiveBuffer, SendBuffer, SendQueue
from .frame import F_RST
from .link import FrameLink
from .pacing import MAX_MAX_POLL, adaptive_poll
from .protocol import MAX_SERVICE, Due, Protocol, State
from .segment import (
    MAX_FULL, MAX_MTU, MIN_MTU, PER_FRAME, SEGMENT, LateSource, SegmentPacker, unpack,
)
from .sizing import LARGEST, START, FrameSize
from .timer import RetransmitTimer
from .transport import Transport
from .util import wait_until

log = logging.getLogger("clipstream")

YIELD_PAUSE = 5              # while yielding, pause this many times as long as a read takes
MAX_YIELD_PAUSE = 0.5
IDLE_POLLS = 8               # look at least this often within ``idle_timeout``
RST_LINGER = 1.0             # keep defending our RST against overwrites
REWRITE_PAUSE = 0.1          # default for ``rewrite_pause``
HOLD_BACK = 0.005            # seconds, of a few bytes to send, for more that may follow


class ConnectionError(RuntimeError):
    pass


class ConnectionTimeout(ConnectionError, TimeoutError):
    """The operation's ``timeout`` elapsed; the connection itself is intact."""

    sent = 0                 # if it was `send`: how many bytes were queued all the same


class Connection:
    """
    mtu           max payload bytes per frame (after compression), at first. Smaller frames are
                  used if the link doesn't take those, down to 64 KiB (None = 256 KiB)
    max_mtu       a long transfer also tries larger frames, up to this, and keeps to them if
                  they are faster (None = 4 MiB, or ``mtu`` if that is given: then none larger)
    poll          seconds between clipboard checks
    max_poll      after 2 s in which nothing was sent or received, check less and less often,
                  up to this many seconds apart, for instance to start fewer clipboard helpers
                  (None = always ``poll``). The next thing the peer sends may then be noticed
                  that much later, but what we send ourselves isn't delayed. It is at most an
                  eighth of ``idle_timeout``, and should be of the peer's too
    rtx_base      retransmit timeout until a round trip has been measured
    rtx_cap       upper bound for the backed-off retransmit timeout
    max_outstanding  send buffer size, in MTUs (at least two full frames). More is no faster:
                  now and then all of it is copied, and everything waits for that
    recv_buffer   unread bytes after which the peer is told to pause
    idle_timeout  give up when the peer is silent this long (None = never).
                  An idle connection is probed several times within it. With None,
                  a peer lost while connecting may go unnoticed until you send.
    io_timeout    give up when the clipboard stays unusable this long
    linger        min. time to keep answering the peer after a clean close
    rewrite_pause  a frame replaced by other content is written again at once. But
                  if that keeps happening and the peer stays silent, a growing pause
                  comes before each rewrite, up to this long (0 = none). So a program
                  that clears or changes the clipboard whenever we write can't make us
                  write all the time.
    service       a short name for what the app does with the connection, which the peer
                  is told
    expects       refuse a peer that gives another name for its ``service``, and tell it so.
                  Give it on the passive side, which then goes on waiting; if only the active
                  one refuses, both fail. A peer that gives none is accepted
    keep_copy     while there is nothing to send, leave alone for so many seconds what someone
                  copies, instead of replacing it to see if the peer is still there. 0 =
                  don't, None = for ever. Needed on both sides; the shorter time counts. A
                  peer that is lost goes unnoticed for so much longer, also by who waits
                  for its answer, unless you send something
    """

    def __init__(
        self,
        transport: Transport,
        active: bool,
        password: Optional[bytes] = None,
        mtu: Optional[int] = None,
        compress: bool = True,
        poll: float = 0.01,
        rtx_base: float = 0.5,
        rtx_cap: float = 8.0,
        max_outstanding: int = 2,
        recv_buffer: int = 8 * 1024 * 1024,
        idle_timeout: Optional[float] = 60.0,
        io_timeout: float = 15.0,
        linger: float = 1.0,
        rewrite_pause: float = REWRITE_PAUSE,
        service: str = "",
        expects: str = "",
        keep_copy: Optional[float] = 0,
        max_poll: Optional[float] = None,
        max_mtu: Optional[int] = None,
    ) -> None:
        largest = max_mtu or mtu or LARGEST
        start = mtu or min(START, largest)
        if not MIN_MTU <= start <= MAX_MTU or mtu == 0:
            raise ValueError(f"mtu must be between {MIN_MTU} and {MAX_MTU} bytes")
        if not start <= largest <= MAX_MTU or max_mtu == 0:
            raise ValueError(f"max_mtu must be between mtu and {MAX_MTU} bytes")
        if poll <= 0:
            raise ValueError("poll must be positive")
        if max_poll is not None and not 0 < max_poll <= MAX_MAX_POLL:
            raise ValueError(f"max_poll must be positive, and at most {MAX_MAX_POLL:g}")
        if not rewrite_pause >= 0:
            raise ValueError("rewrite_pause must not be negative")
        if keep_copy is not None and not keep_copy >= 0:
            raise ValueError("keep_copy must not be negative")
        if max(len(service.encode()), len(expects.encode())) > MAX_SERVICE:
            raise ValueError(f"the name of a service can't have more than {MAX_SERVICE} bytes")
        cipher = None
        if password is not None:
            from .secure import Cipher
            cipher = Cipher(password)

        self.poll = poll
        self._max_poll = max_poll or poll
        if idle_timeout:             # or the peer's question whether we are there, and our
            self._max_poll = min(self._max_poll, idle_timeout / IDLE_POLLS)  # answer, may be late
        self._pausing = False        # for longer than ``poll``
        self._answering = False      # we wait for the app to answer
        segment = start // math.ceil(start / SEGMENT)  # so that they fill a frame
        largest = min(largest, MAX_FULL * segment)
        self._packer = SegmentPacker(segment, compress)
        raw_max = self._packer.raw_max
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._queue = SendQueue(self._lock, max(max_outstanding * start, 2 * largest,
                                                2 * PER_FRAME * raw_max))
        self._send = SendBuffer(segment, raw_max, self._queue, max_delay=min(poll, HOLD_BACK),
                                size=FrameSize(start, largest, segment))
        self._late: Optional[LateSource] = None  # see `send_from`
        self._frame_size = start     # in the log
        self._recv = ReceiveBuffer(recv_buffer)
        self._protocol = Protocol(active, self._send, self._recv,
                                  RetransmitTimer(rtx_base, rtx_cap, poll),
                                  idle_timeout, linger, io_timeout, rewrite_pause, service, expects,
                                  keep_copy)
        self._link = FrameLink(transport, self._protocol.role, cipher, io_timeout)

        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: Optional[threading.Thread] = None

    # -- public API ---------------------------------------------------------
    @property
    def bytes_acked(self) -> int:
        """App bytes the peer has confirmed."""
        return self._send.bytes_acked

    def start(self) -> None:
        """Start the engine, unless it has been. `connect()` does this too."""
        with self._lock:  # or `abort` could miss a thread that is just starting
            if self._thread is not None:
                return
            thread = threading.Thread(target=self._run, name="clipstream", daemon=True)
            thread.start()
            self._thread = thread  # only now, as one that doesn't run can't be waited for

    def connect(self, timeout: float = 30.0) -> None:
        self.start()
        with self._cond:
            if not wait_until(self._cond, lambda: self._dead() or not self._protocol.connecting,
                              timeout):
                hint = f" ({self._protocol.refused})" if self._protocol.refused else ""
                if self._link.undecodable:
                    hint = (" (a clipstream peer is there but its frames can't be"
                            f" decoded: {self._link.undecodable})")
                raise ConnectionTimeout("handshake timed out" + hint)
            if not self._protocol.error and (self._protocol.state == State.ESTABLISHED
                                             or self._protocol.closed_cleanly):
                return
            failure = self._failure()
        self.abort()  # returns once the peer has been told of the error, if that is possible
        raise failure

    def send(self, data: bytes, timeout: Optional[float] = None) -> None:
        """Queue ``data``, blocking while the send buffer is full. After a
        `ConnectionTimeout`, its ``sent`` says how many bytes of it will still be
        delivered: go on after those."""
        deadline = None if timeout is None else time.monotonic() + timeout
        off = 0
        with memoryview(data).cast("B") as mv, self._cond:
            while off < len(mv):
                left = None if deadline is None else deadline - time.monotonic()
                if not wait_until(self._cond, lambda: self._dead() or self._send.closing
                                  or self._queue.has_room, left):
                    timed_out = ConnectionTimeout("send timed out (backpressure)")
                    timed_out.sent = off
                    raise timed_out
                if self._dead():
                    raise self._failure()
                if self._send.closing:
                    raise ConnectionError("send side already closed")
                if self._send.source is not self._queue:
                    raise ConnectionError("the connection takes its data from elsewhere")
                off += self._queue.add(mv[off:])
                self._data_queued()

    def send_from(self, source: LateSource) -> None:
        """From now on, take what to send from ``source`` instead of `send`, as late as
        possible: each time a frame is made. It has to call `data_waiting` whenever it gets
        something."""
        with self._cond:
            if (self._queue.waiting or self._send.closing
                    or self._send.source is not self._queue):
                raise ConnectionError("the connection is in use")
            self._send.source, self._send.late, self._late = source, True, source
            if source.waiting:
                self._data_queued()

    def data_waiting(self) -> None:
        """For the source of `send_from`: it has something, or more, to send."""
        with self._cond:
            self._data_queued()

    def _data_queued(self) -> None:
        first = self._protocol.data_queued(time.monotonic())
        if self._answering:
            self._cond.notify_all()
        elif first or self._pausing:
            self._wake.set()

    def recv(self, n: Optional[int] = None, timeout: Optional[float] = None) -> bytes:
        """Return up to ``n`` bytes (all available if ``n`` is None). Returns
        ``b''`` only at end of stream, or if ``n`` is 0; raises `ConnectionTimeout` on
        timeout and `ConnectionError` if the stream ended without the peer closing it."""
        if n is not None and n < 0:
            raise ValueError("n must not be negative")
        if n == 0:
            return b""
        with self._cond:
            buf = self._recv
            if self._late is not None and not buf.unread:
                buf.awaited = True
                self._cond.notify_all()
            if not wait_until(self._cond, lambda: buf.unread or buf.eof or self._dead(), timeout):
                raise ConnectionTimeout("recv timed out")
            if buf.unread:
                out = buf.take(n)
                if self._protocol.data_read():
                    self._wake.set()
                return out
            if buf.eof:
                return b""
            raise self._failure()

    def recv_exact(self, n: int, timeout: Optional[float] = None) -> bytes:
        """Read exactly ``n`` bytes, or fewer if EOF is reached first. On
        timeout nothing is consumed."""
        if n < 0:
            raise ValueError("n must not be negative")
        buf = bytearray()
        deadline = None if timeout is None else time.monotonic() + timeout
        while len(buf) < n:
            left = None if deadline is None else max(0.0, deadline - time.monotonic())
            try:
                chunk = self.recv(n - len(buf), timeout=left)
            except ConnectionTimeout:
                with self._cond:
                    self._recv.put_back(buf)
                raise
            if not chunk:
                break
            buf += chunk
        return bytes(buf)

    def send_eof(self) -> None:
        """Mark the end of our stream without waiting for delivery."""
        with self._cond:
            self._send.closing = True
            self._cond.notify_all()
        self._wake.set()

    def wait_sent(self, timeout: Optional[float] = None) -> bool:
        """Wait until our stream has ended, with `send_eof`, and the peer has
        acknowledged all of it. Returns False on timeout, raises if the
        connection failed first."""
        with self._cond:
            if not wait_until(self._cond, lambda: self._send.fin_acked or self._dead(), timeout):
                return False
            # A peer may close first if it has everything we sent so far. That is
            # only all of it if we had ended our stream.
            if not self._send.fin_acked and not (
                    self._send.closing and self._protocol.closed_cleanly):
                raise self._failure("connection closed before all data was acknowledged")
            return True

    def close(self, timeout: Optional[float] = None) -> None:
        """Half-close: flush everything, send FIN and wait until the peer has
        acknowledged it. Raises if delivery could not be confirmed. Receiving
        still works afterwards; finish with `shutdown()`."""
        with self._cond:
            if self._thread is None or self._protocol.connecting:
                raise ConnectionError("not connected")
        self.send_eof()
        if not self.wait_sent(timeout):
            raise ConnectionTimeout("close timed out; delivery is not confirmed")

    def shutdown(self, timeout: float = 5.0) -> None:
        """Stop the engine. After `close()` or `send_eof()` this first waits up to ``timeout``
        for the peer to close too; otherwise the peer is told we're gone."""
        with self._cond:
            t = self._thread
            if t is None or t is threading.current_thread():
                self._stop.set()
                return
            if self._send.closing:
                wait_until(self._cond, self._dead, timeout)
            p = self._protocol
            if p.state in (State.LISTEN, State.SYN_SENT):
                self._stop.set()
            else:
                p.shut_down()
        self._wake.set()
        t.join(timeout=self._protocol.linger_time() + RST_LINGER + 2.0)
        self._stop.set()

    def abort(self, reason: str = "aborted") -> None:
        """Drop the connection and tell the peer why. No-op once closed."""
        with self._cond:
            self._protocol.abort(reason)
            self._cond.notify_all()
            t = self._thread
        self._wake.set()
        if t is not None and t is not threading.current_thread():
            t.join(timeout=RST_LINGER + 2.0)
        self._stop.set()

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException],
                 tb: Optional[TracebackType]) -> None:
        if exc_type is not None:
            # Never let the peer mistake a partial stream for a complete one.
            self.abort(exc_type.__name__)
            return
        try:
            self.close()
        finally:
            self.shutdown()

    # -- helpers (lock held) --------------------------------------------------
    def _dead(self) -> bool:
        return (self._protocol.error is not None or self._protocol.state == State.CLOSED
                or self._stop.is_set())

    def _failure(self, default: str = "connection closed") -> ConnectionError:
        return ConnectionError(self._protocol.error or default)

    # -- engine thread --------------------------------------------------------
    def _run(self) -> None:
        p = self._protocol
        try:
            while not self._stop.is_set():
                if p.rst_reason is not None:
                    self._send_rst()
                    break
                self._step()
                with self._lock:
                    if p.finished(time.monotonic()):
                        break
                    pause = self._pause()
                if p.rst_reason is None:
                    self._wake.wait(pause)
                self._wake.clear()
        except Exception as e:  # noqa: BLE001 - surfaced to callers
            with self._cond:
                p.fail(f"{type(e).__name__}: {e}", tell_peer=False)
        finally:
            with self._cond:
                p.state = State.CLOSED
                self._cond.notify_all()

    def _pause(self) -> float:
        """How long to wait before looking at the clipboard again. What someone has copied may
        stay for long, and without a change counter it is read each time: if that takes
        long, as for large contents, do it less often."""
        now = time.monotonic()
        pause = adaptive_poll(self.poll, self._max_poll, self._protocol.quiet(now))
        if self._protocol.yielding(now):
            pause = max(pause, min(YIELD_PAUSE * self._link.took, MAX_YIELD_PAUSE))
        self._pausing = pause > self.poll
        if held := self._send.held_back(now):
            pause = min(pause, held)
        if self._send.can_go and (spaced := self._protocol.spaced(now)):
            pause = min(pause, spaced)
        return pause

    def _step(self) -> None:
        if not self._needless_look():
            self._receive()
        self._await_reply()
        self._wake.clear()  # what has come until now goes along, without another look
        self._fill_window(ahead=False)
        self._transmit()
        # While the peer is busy with this segment, get the next one ready.
        self._fill_window(ahead=True)

    def _needless_look(self) -> bool:
        """True if something can go, and the last look is more recent than another would take, or
        if the last one hung and the peer needs time to write something else."""
        return (self._send.can_go and self._link.looked(self._link.took)
                or self._protocol.gives_way(time.monotonic()))

    def _receive(self, force: bool = False) -> None:
        f = self._link.read(force)
        if self._link.hangs:
            with self._lock:
                self._protocol.read_hung(time.monotonic())
        if f is None:
            return
        # Only this thread changes what wants_data() looks at.
        wanted = self._protocol.wants_data(f)
        data = unpack(f.payload, skip=self._recv.next_seq - f.seq) if wanted else None
        with self._cond:
            if wanted and data is None:
                self._protocol.fail("peer sent an invalid segment")
            else:
                self._protocol.on_frame(f, data, time.monotonic())
            self._cond.notify_all()

    def _await_reply(self) -> None:
        """Give the app a moment to answer what it got, or to start or close the stream,
        to save a frame for the ACK."""
        with self._cond:
            now = time.monotonic()
            wait = self._protocol.reply_wait(now)
            if not wait:
                return
            end = now + wait
            left = self._protocol.answer_wait
            if self._late is not None:
                # It can tell once it has seen everything, which doesn't take long.
                wait_until(self._cond, lambda: self._recv.awaited or self._dead(), wait)
                left = self._late.reply_wait
            self._answering = True
            added = True
            while added and not self._dead():
                now = time.monotonic()
                wait = min(end - now, left(now))
                added = wait > 0 and self._cond.wait(wait)  # then it may soon have all of it
            self._answering = False

    def _fill_window(self, ahead: bool) -> None:
        """Put the next segments in flight if nothing is; with ``ahead``, build those
        after them so they're ready when the ACK arrives."""
        with self._cond:
            due = self._protocol.segment_due(ahead, time.monotonic())
        while due:
            segment = self._packer.pack(self._send.source, self._send.size.now)
            with self._cond:
                self._protocol.add_segment(*segment)
                # If there was nothing to take, don't ask for it again at once.
                due = segment[0] > 0 and self._protocol.segment_due(ahead, time.monotonic())
                self._cond.notify_all()
        with self._cond:
            launched = self._protocol.launch(time.monotonic())
        # Not before, or what had to wait would be left out of this frame.
        if launched and self._late is not None:
            self._send.hurried = self._late.hurried(time.monotonic())
            if self._send.hurried:
                self._send.size.hurry()

    def _transmit(self) -> None:
        rechecked = False
        while True:
            with self._cond:
                now = time.monotonic()
                self._protocol.copied_at = self._link.copied_at
                if not self._protocol.check_alive(now):
                    self._cond.notify_all()
                    return
                due = self._protocol.frame_due(now, self._link.take_clobbered())
                if due == Due.NOTHING:
                    return
                if due == Due.NOW or rechecked or self._link.hangs:
                    f = self._protocol.build_frame(due, now)
                    break
            # About to retransmit: make sure the answer isn't already there. Not if the
            # clipboard has just hung, as that takes seconds, and only a write may help.
            self._receive(force=True)
            rechecked = True

        self._log_frame_size()
        ok = self._link.write(f)
        with self._lock:
            self._protocol.frame_written(f, ok, time.monotonic())  # the write may be slow

    def _log_frame_size(self) -> None:
        size = self._send.size
        if size.now != self._frame_size:
            self._frame_size = size.now
            log.debug("%s frame size is now %d KiB: %s", self._link.name, size.now // 1024,
                      size.why)

    def _send_rst(self) -> None:
        """Tell the peer it's over, rewriting the RST if a frame the peer had
        already under way replaces it."""
        p = self._protocol
        if p.state == State.LISTEN:
            return
        end = time.monotonic() + RST_LINGER
        write = True
        while time.monotonic() < end:
            if write:
                write = not self._link.write(p.build_rst())
            time.sleep(self.poll)
            f = self._link.read()
            if f is not None:
                if f.flags & F_RST:
                    return
                write = write or f.session >> 32 == p.session >> 32
