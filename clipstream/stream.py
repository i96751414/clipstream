"""A reliable, full-duplex byte stream over a single shared clipboard slot.

The clipboard holds exactly one value and every write fully replaces it, so
the medium is inherently half-duplex and single-slot: you can never have more
than one frame "in flight" on the wire. The engine therefore runs a
**per-direction stop-and-wait ARQ** (window 1) and emulates full duplex by
*piggybacking*: every frame carries the sender's unacked segment (if any) and a
cumulative ACK of the other direction. A newer frame is thus always a superset
of the one it overwrites, which is what makes overwriting safe.

Loss (both peers write at once, a human overwrites the clipboard, a sync tool
skips an update) is repaired by whichever peer is waiting for something: it
retransmits after a timeout derived from the measured round trip, with
exponential backoff and jitter. A duplicate segment always gets its ACK
repeated, since the duplicate means the first ACK was lost.

Threading: one background thread runs the engine and is the only one to touch
the transport. Clipboard access, (de)compression and encoding happen *without*
the lock held, so API calls and their timeouts never wait on a slow clipboard.
"""

from __future__ import annotations

import random
import secrets
import sys
import threading
import time
import zlib
from typing import Optional

from .clipboard import ClipboardBusy, Transport
from .frame import (
    F_ACK, F_DATA, F_FIN, F_HOLD, F_PING, F_RST, F_SYN, F_ZLIB,
    Frame, ROLE_ACTIVE, ROLE_PASSIVE, looks_like_frame,
)

# connection states
LISTEN = "LISTEN"            # passive, no peer yet
SYN_SENT = "SYN_SENT"        # active, waiting for SYN-ACK
SYN_RCVD = "SYN_RCVD"        # passive, SYN seen but peer not proven alive
ESTABLISHED = "ESTABLISHED"
CLOSED = "CLOSED"

MIN_MTU = 128
MAX_MTU = 64 * 1024 * 1024
MAX_RAW = 4 * 1024 * 1024    # most uncompressed data we pack in one segment
RAW_FACTOR = 16              # ... and at most this many times the MTU
MAX_INFLATE = MAX_MTU        # most a received segment may decompress to
HOLD_PROBE = 2.0             # probe a full peer after this long without news
RST_LINGER = 1.0             # keep defending our RST against overwrites


class ConnectionError(RuntimeError):
    pass


class ConnectionTimeout(ConnectionError, TimeoutError):
    """The operation's ``timeout`` elapsed; the connection itself is intact."""


class _Segment:
    __slots__ = ("seq", "flags", "payload", "raw_len", "first_tx")

    def __init__(self, seq, flags, payload, raw_len):
        self.seq = seq
        self.flags = flags
        self.payload = payload
        self.raw_len = raw_len
        self.first_tx = 0  # tx of the first frame that carried it; 0 = unsent


class Connection:
    """
    mtu           max payload bytes per frame (after compression)
    poll          seconds between clipboard checks
    rtx_base      retransmit timeout until a round trip has been measured
    rtx_cap       upper bound for the backed-off retransmit timeout
    max_outstanding  send buffer size, in MTUs (at least two full segments)
    recv_buffer   unread bytes after which the peer is told to pause
    idle_timeout  give up when the peer is silent this long (None = never).
                  An idle connection is probed several times within it.
    io_timeout    give up when the clipboard stays unusable this long
    linger        min. time to keep answering the peer after a clean close
    """

    def __init__(
        self,
        transport: Transport,
        active: bool,
        password: Optional[bytes] = None,
        mtu: int = 256 * 1024,
        compress: bool = True,
        poll: float = 0.01,
        rtx_base: float = 0.5,
        rtx_cap: float = 8.0,
        max_outstanding: int = 4,
        recv_buffer: int = 8 * 1024 * 1024,
        idle_timeout: Optional[float] = 60.0,
        io_timeout: float = 15.0,
        linger: float = 1.0,
        debug: bool = False,
    ):
        if not MIN_MTU <= mtu <= MAX_MTU:
            raise ValueError(f"mtu must be between {MIN_MTU} and {MAX_MTU} bytes")
        if poll <= 0:
            raise ValueError("poll must be positive")
        self.transport = transport
        self.role = ROLE_ACTIVE if active else ROLE_PASSIVE
        self.mtu = mtu
        self.compress = compress
        self.poll = poll
        self.rtx_base = rtx_base
        self.rtx_min = min(rtx_base, 0.1)
        self.rtx_cap = rtx_cap
        self.recv_buffer = max(1, recv_buffer)
        self.idle_timeout = idle_timeout or None
        self.keepalive = min(10.0, idle_timeout / 4) if idle_timeout else None
        self.io_timeout = io_timeout
        self.linger = linger
        self.debug = debug

        self.cipher = None
        if password is not None:
            from .secure import Cipher
            self.cipher = Cipher(password)

        # high half: the active peer's nonce; low half: the passive peer's
        self.session = (secrets.randbelow(0xFFFFFFFF) + 1) << 32 if active else 0
        self.state = SYN_SENT if active else LISTEN

        # send side
        self._raw_max = max(mtu, min(MAX_RAW, mtu * RAW_FACTOR))
        self._out = bytearray()          # app bytes not yet in a segment
        self._out_cap = max(max_outstanding * mtu, 2 * self._raw_max)
        self._out_since = 0.0            # when _out last became non-empty
        self._cur: Optional[_Segment] = None   # in flight
        self._next: Optional[_Segment] = None  # built ahead of time
        self.snd_una = 0                 # first unacked segment
        self.snd_nxt = 0                 # next seq to assign
        self._fin_queued = False
        self._fin_seq: Optional[int] = None
        self._fin_after_eof = False      # every frame with our FIN acks theirs
        self._peer_hold = False
        self.bytes_acked = 0             # app bytes confirmed by the peer

        # receive side
        self.rcv_nxt = 0                 # next segment index we expect
        self._in = bytearray()           # received, not yet read by the app
        self._eof = False                # peer's FIN reached in order
        self._told_hold = False

        # what we owe the peer
        self._owe_now = active           # write a frame at once (SYN, ACK, ...)
        self._owe_later = False          # ... when the retransmit timer fires
        self._retry = False              # our frame was lost: skip the timer

        # clipboard bookkeeping (engine thread only)
        self._slot_text: Optional[str] = None  # last text known to be on the clipboard
        self._seen_token = object()
        self._io_failing: dict[str, float] = {}  # operation -> time of first failure
        self._undecodable = 0

        # timing
        self._tx = 0
        self._sent_at: dict[int, float] = {}  # tx -> time written, for RTT samples
        self._peer_tx = 0
        self._srtt: Optional[float] = None
        self._rttvar = 0.0
        self._backoff = 1.0
        self._wrote_at = 0.0
        self._deadline = 0.0
        self._last_heard = 0.0
        self._closed_at: Optional[float] = None

        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._error: Optional[str] = None
        self._rst_reason: Optional[str] = None  # set -> engine sends RST and exits

    # -- public API ---------------------------------------------------------
    def start(self):
        self._thread = threading.Thread(target=self._run, name="clipstream", daemon=True)
        self._thread.start()

    def connect(self, timeout: float = 30.0):
        if self._thread is None:
            self.start()
        with self._cond:
            if not self._wait(lambda: self.state not in (LISTEN, SYN_SENT, SYN_RCVD),
                              timeout):
                hint = ""
                if self._undecodable:
                    hint = (" (a clipstream peer is there but its frames can't be"
                            " decoded: different password or version?)")
                raise ConnectionTimeout("handshake timed out" + hint)
            if self._error or self.state != ESTABLISHED and not self._clean():
                raise ConnectionError(self._error or "connection closed")

    def send(self, data: bytes, timeout: Optional[float] = None):
        """Queue ``data``, blocking while the send buffer is full."""
        deadline = None if timeout is None else time.monotonic() + timeout
        off = 0
        with memoryview(data).cast("B") as mv, self._cond:
            while off < len(mv):
                left = None if deadline is None else deadline - time.monotonic()
                if not self._wait(lambda: self._dead() or self._fin_queued
                                  or len(self._out) < self._out_cap, left):
                    raise ConnectionTimeout("send timed out (backpressure)")
                if self._dead():
                    raise ConnectionError(self._error or "connection closed")
                if self._fin_queued:
                    raise ConnectionError("send side already closed")
                take = min(self._out_cap - len(self._out), len(mv) - off)
                if not self._out:
                    self._out_since = time.monotonic()
                self._out += mv[off:off + take]
                off += take

    def recv(self, n: Optional[int] = None, timeout: Optional[float] = None) -> bytes:
        """Return up to ``n`` bytes (all available if ``n`` is None). Returns
        ``b''`` only at end of stream; raises `ConnectionTimeout` on timeout and
        `ConnectionError` if the stream ended without the peer closing it."""
        if n is not None and n <= 0:
            return b""
        with self._cond:
            if not self._wait(lambda: self._in or self._eof or self._dead(), timeout):
                raise ConnectionTimeout("recv timed out")
            if self._in:
                if n is None or n >= len(self._in):
                    out = bytes(self._in)
                    self._in.clear()
                else:
                    out = bytes(self._in[:n])
                    del self._in[:n]
                if self._told_hold and len(self._in) <= self.recv_buffer // 2:
                    self._told_hold = False
                    self._owe_now = True  # window update
                    self._wake.set()
                return out
            if self._eof:
                return b""
            raise ConnectionError(self._error or "connection closed")

    def recv_exact(self, n: int, timeout: Optional[float] = None) -> bytes:
        """Read exactly ``n`` bytes, or fewer if EOF is reached first. On
        timeout nothing is consumed."""
        buf = bytearray()
        deadline = None if timeout is None else time.monotonic() + timeout
        while len(buf) < n:
            left = None if deadline is None else max(0.0, deadline - time.monotonic())
            try:
                chunk = self.recv(n - len(buf), timeout=left)
            except ConnectionTimeout:
                with self._cond:
                    self._in[:0] = buf
                raise
            if not chunk:
                break
            buf += chunk
        return bytes(buf)

    def send_eof(self):
        """Mark the end of our stream without waiting for delivery."""
        with self._cond:
            self._fin_queued = True
            self._cond.notify_all()
        self._wake.set()

    def wait_sent(self, timeout: Optional[float] = None) -> bool:
        """After `send_eof`: wait until the peer has acknowledged everything.
        Returns False on timeout, raises if the connection failed first."""
        with self._cond:
            if not self._fin_queued:
                raise ConnectionError("wait_sent() needs send_eof() first")
            if not self._wait(lambda: self._fin_done() or self._dead(), timeout):
                return False
            if not self._fin_done() and not self._clean():
                raise ConnectionError(
                    self._error or "connection closed before all data was acknowledged")
            return True

    def close(self, timeout: Optional[float] = None):
        """Half-close: flush everything, send FIN and wait until the peer has
        acknowledged it. Raises if delivery could not be confirmed. Receiving
        still works afterwards; finish with `shutdown()`."""
        with self._cond:
            if self._thread is None or self.state in (LISTEN, SYN_SENT, SYN_RCVD):
                raise ConnectionError("not connected")
        self.send_eof()
        if not self.wait_sent(timeout):
            raise ConnectionTimeout("close timed out; delivery is not confirmed")

    def shutdown(self, timeout: float = 5.0):
        """Stop the engine. After `close()` or `send_eof()` this first waits up to ``timeout``
        for the peer to close too; otherwise the peer is told we're gone."""
        t = self._thread
        if t is None or t is threading.current_thread():
            self._stop.set()
            return
        with self._cond:
            if self._fin_queued:
                self._wait(self._dead, timeout)
            if self.state in (LISTEN, SYN_SENT):
                self._stop.set()
            elif self.state != CLOSED and self._rst_reason is None:
                self._rst_reason = "peer shut down"
        self._wake.set()
        t.join(timeout=self._linger_time() + RST_LINGER + 2.0)
        self._stop.set()

    def abort(self, reason: str = "aborted"):
        """Drop the connection and tell the peer why. No-op once closed."""
        with self._cond:
            if self.state != CLOSED and self._error is None:
                self._error = f"connection aborted: {reason}"
                self._rst_reason = reason
            self._cond.notify_all()
        self._wake.set()
        t = self._thread
        if t is not None and t is not threading.current_thread():
            t.join(timeout=RST_LINGER + 2.0)
        self._stop.set()

    def __enter__(self):
        if self._thread is None:
            self.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is not None:
            # Never let the peer mistake a partial stream for a complete one.
            self.abort(exc_type.__name__)
            return
        try:
            self.close()
        finally:
            self.shutdown()

    # -- helpers (lock held) --------------------------------------------------
    def _wait(self, pred, timeout: Optional[float]) -> bool:
        return bool(self._cond.wait_for(pred, timeout))

    def _dead(self) -> bool:
        return self._error is not None or self.state == CLOSED or self._stop.is_set()

    def _clean(self) -> bool:
        """Closed normally: both streams were completely delivered."""
        return self._closed_at is not None

    def _fin_done(self) -> bool:
        return self._fin_seq is not None and self.snd_una > self._fin_seq

    def _rto(self) -> float:
        if self._srtt is None:
            return self.rtx_base
        # Keep a margin even if round trips look steady: a needless rewrite of a
        # big frame costs far more than noticing a rare loss a little later.
        rto = self._srtt + max(4 * self._rttvar, self._srtt / 2, 2 * self.poll)
        if not self.bytes_acked:
            rto = max(rto, self.rtx_base)  # only small handshake frames measured
        return min(max(rto, self.rtx_min), max(self.rtx_cap, 2 * self._srtt))

    def _linger_time(self) -> float:
        return min(max(self.linger, 3 * self._rto()), 5.0)

    def _fail(self, msg: str, tell_peer: bool = True):
        if self._error is None:
            self._error = msg
            if tell_peer:
                self._rst_reason = msg
        self._cond.notify_all()

    def _log(self, *a):
        if self.debug:
            print(f"[{self.role} {time.monotonic():.3f}]", *a, file=sys.stderr)

    # -- engine thread --------------------------------------------------------
    def _run(self):
        try:
            while not self._stop.is_set():
                if self._rst_reason is not None:
                    self._send_rst()
                    break
                self._step()
                if self._finished():
                    break
                if self._rst_reason is None:
                    self._wake.wait(self.poll)
                self._wake.clear()
        except Exception as e:  # surfaced to callers
            with self._cond:
                if self._error is None:
                    self._error = f"{type(e).__name__}: {e}"
        finally:
            with self._cond:
                self.state = CLOSED
                self._cond.notify_all()

    def _finished(self) -> bool:
        with self._lock:
            if self._error is not None:
                return self._rst_reason is None
            if self.state != CLOSED or self._owe_now:
                return False
            assert self._closed_at is not None  # set by _set_closed()
            # We only know the peer got our last ACK if our own FIN carried it.
            return (self._fin_after_eof
                    or time.monotonic() - self._closed_at > self._linger_time())

    def _step(self):
        self._receive()
        self._fill_window(ahead=False)
        self._transmit()
        # While the peer is busy with this segment, get the next one ready.
        self._fill_window(ahead=True)

    # -- engine: clipboard access ---------------------------------------------
    def _io(self, name, *args):
        """Run a transport operation -> (ok, value). A busy clipboard is
        tolerated until it has been unusable for ``io_timeout``."""
        try:
            value = getattr(self.transport, name)(*args)
        except ClipboardBusy as e:
            now = time.monotonic()
            self._log("BUSY", name, e)
            if now - self._io_failing.setdefault(name, now) > self.io_timeout:
                raise
            return False, None
        self._io_failing.pop(name, None)
        return True, value

    def _receive(self, force: bool = False):
        f = self._read_frame(force)
        if f is None:
            return
        data = None
        if f.flags & F_DATA and f.seq == self.rcv_nxt and f.session == self.session:
            data = f.payload
            if f.flags & F_ZLIB:
                z = zlib.decompressobj()
                try:
                    data = z.decompress(data, MAX_INFLATE)
                except zlib.error:
                    data = None
                if data is None or not z.eof:
                    with self._cond:
                        self._fail("peer sent an invalid compressed segment")
                    return
        with self._cond:
            self._on_frame(f, data, time.monotonic())
            self._cond.notify_all()

    def _read_frame(self, force: bool) -> Optional[Frame]:
        """The peer's frame if the clipboard holds one we haven't seen."""
        ok, tok = self._io("token")
        if not ok or (tok is not None and tok == self._seen_token and not force):
            return None
        ok, text = self._io("read")
        if not ok or text is None:
            return None  # token not recorded: we'll look again next time
        self._seen_token = tok
        if text == self._slot_text:
            return None
        self._slot_text = text
        f = Frame.unpack(text, self.cipher)
        if f is None:
            if looks_like_frame(text):
                self._undecodable += 1
            else:
                self._retry = True  # foreign text clobbered the slot: reclaim it
            return None
        if f.src == self.role:
            return None
        self._log("READ ", f)
        return f

    def _write_frame(self, f: Frame) -> bool:
        text = f.pack(self.cipher)
        ok, _ = self._io("write", text)
        if not ok:
            return False
        self._slot_text = text
        # If the peer wrote between our write and this token() call its frame is
        # masked. That is repaired by the forced read before any retransmission.
        ok, tok = self._io("token")
        if ok:
            self._seen_token = tok
        self._log("WROTE", f)
        return True

    # -- engine: inbound (lock held) --------------------------------------------
    def _on_frame(self, f: Frame, data: Optional[bytes], now: float):
        if self._error is not None:
            return
        opening = bool(f.flags & F_SYN) and not f.flags & F_ACK
        same_peer = f.session >> 32 == self.session >> 32

        # A stale SYN can sit on the clipboard long after its author gave up. So
        # until the peer proves it is alive by answering our SYN-ACK, any newer
        # SYN replaces the session, and nothing but a SYN can start one.
        if self.role == ROLE_PASSIVE and opening:
            if self.state in (LISTEN, SYN_RCVD):
                if self.state == LISTEN or not same_peer:
                    self.session = f.session | (secrets.randbelow(0xFFFFFFFF) + 1)
                    self.state = SYN_RCVD
                    self._backoff = 1.0
                    self._peer_tx = 0
                if f.tx > self._peer_tx:
                    self._peer_tx = f.tx
                    self._owe_now = True
            elif self.state == ESTABLISHED and not same_peer:
                self._fail("peer restarted with a new connection", tell_peer=False)
            return
        if self.state == LISTEN:
            return

        if self.state in (SYN_SENT, SYN_RCVD) and f.flags & F_RST and same_peer:
            if self.role == ROLE_PASSIVE:
                self.state, self.session = LISTEN, 0  # that peer gave up
                self._owe_now = False
            else:
                self._fail(self._rst_text(f), tell_peer=False)
            return
        if self.state == SYN_SENT:
            if same_peer and f.flags & F_SYN and f.session & 0xFFFFFFFF:
                self.session = f.session
                self.state = ESTABLISHED
                self._peer_tx = f.tx
                self._last_heard = now
                self._backoff = 1.0
                self._owe_now = True  # third leg of the handshake
                self._sample_rtt(f.echo, now)
            return

        if f.session != self.session or f.tx <= self._peer_tx:
            return  # another connection, or an old frame resurfacing
        self._peer_tx = f.tx
        self._last_heard = now
        self._backoff = 1.0

        if f.flags & F_RST:
            if self.state == CLOSED:
                return
            idle = not self._out and self._next is None and (
                self._cur is None or not self._cur.flags & F_DATA)
            if self._eof and idle:
                self._set_closed(now)  # nothing was lost in either direction
                self._fin_after_eof = True
            else:
                self._fail(self._rst_text(f), tell_peer=False)
            return
        if f.flags & F_SYN:
            self._owe_now = True  # our third leg was lost
            return
        if self.state == SYN_RCVD:
            self.state = ESTABLISHED
            self._sample_rtt(f.echo, now)

        self._peer_hold = bool(f.flags & F_HOLD)
        if f.flags & F_PING:
            self._owe_now = True

        cur = self._cur
        if cur is not None and f.ack == cur.seq + 1:
            self.snd_una = f.ack
            self.bytes_acked += cur.raw_len
            self._cur = None
            if f.echo >= cur.first_tx:
                self._sample_rtt(f.echo, now)

        if f.flags & (F_DATA | F_FIN):
            if f.seq == self.rcv_nxt:
                if data:
                    self._in += data
                self.rcv_nxt += 1
                if f.flags & F_FIN:
                    self._eof = True
                self._owe_now = True
            elif f.seq < self.rcv_nxt:
                # Duplicate: our ACK was lost, or is still on its way if we wrote
                # it less than a round trip ago; then only repeat it if needed.
                if (self.state != CLOSED and self._srtt is not None
                        and now - self._wrote_at < self._srtt):
                    self._owe_later = True
                else:
                    self._owe_now = True
                if self.state == CLOSED:
                    self._closed_at = now  # peer still closing: keep lingering

        if self.state != CLOSED and self._eof and self._fin_done():
            self._set_closed(now)

    def _set_closed(self, now: float):
        self.state = CLOSED
        self._closed_at = now

    @staticmethod
    def _rst_text(f: Frame) -> str:
        why = f.payload[:500].decode("utf-8", "replace")
        why = "".join(c if c.isprintable() else "?" for c in why)
        return "connection reset by peer" + (f": {why}" if why else "")

    def _sample_rtt(self, echo: int, now: float):
        """The peer just answered our frame number ``echo``."""
        if echo not in self._sent_at:
            return
        rtt = now - self._sent_at[echo]
        if self._srtt is None:
            self._srtt, self._rttvar = rtt, rtt / 2
        else:
            self._rttvar += (abs(rtt - self._srtt) - self._rttvar) / 4
            self._srtt += (rtt - self._srtt) / 8

    # -- engine: outbound -------------------------------------------------------
    def _fill_window(self, ahead: bool):
        """Put the next segment in flight if the window is open; with ``ahead``,
        build the one after it so it's ready when the ACK arrives."""
        with self._cond:
            if self.state != ESTABLISHED or self._error is not None:
                return
            self._promote()
            if self._next is not None or (self._cur is not None) != ahead:
                return
            n = len(self._out)
            if n:
                # Building early freezes the segment's size, so only do it once
                # it can't grow any more. Otherwise give a trickling writer one
                # poll interval to fill up more than a tiny frame.
                full = n >= self._raw_max or self._fin_queued
                if ahead and not full:
                    return
                if not (full or n >= self.mtu
                        or time.monotonic() - self._out_since >= self.poll):
                    return
            elif not self._fin_queued or self._fin_seq is not None:
                return
            raw = bytes(self._out[:self._raw_max])
        used, payload, flags = self._compress(raw) if raw else (0, b"", 0)
        with self._cond:
            # Only this thread removes from _out; the app may have appended.
            del self._out[:used]
            if self._fin_queued and not self._out:
                flags |= F_FIN
                self._fin_seq = self.snd_nxt
                self._fin_after_eof = self._eof
            self._next = _Segment(self.snd_nxt, flags, payload, used)
            self.snd_nxt += 1
            self._promote()
            self._cond.notify_all()

    def _promote(self):
        if (self._cur is None and self._next is not None
                and not (self._peer_hold and self._next.flags & F_DATA)):
            self._cur, self._next = self._next, None

    def _compress(self, raw: bytes):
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

    def _ping_due(self, now: float) -> bool:
        if self.state != ESTABLISHED:
            return False
        silent = now - self._last_heard
        if self._peer_hold and (self._next is not None or self._out):
            return silent >= HOLD_PROBE
        return self.keepalive is not None and silent >= self.keepalive

    def _transmit(self):
        rechecked = False
        while True:
            with self._cond:
                now = time.monotonic()
                if self._error is not None or self.state == LISTEN:
                    return
                if (self.idle_timeout and self.state == ESTABLISHED
                        and now - self._last_heard > self.idle_timeout):
                    self._fail(f"no response from peer for {self.idle_timeout:g}s")
                    return
                ping = self._ping_due(now)
                cur = self._cur
                waiting = (cur is not None or self._owe_later or ping
                           or self.state in (SYN_SENT, SYN_RCVD))
                urgent = (self._owe_now or (cur is not None and not cur.first_tx)
                          or (self._retry and waiting))
                self._retry = False
                if not urgent and not (waiting and now >= self._deadline):
                    return
                if urgent or rechecked:
                    if not urgent:
                        self._backoff *= 2
                    f = self._build(ping)
                    break
            # About to retransmit: make sure the answer isn't already there.
            self._receive(force=True)
            rechecked = True

        if self._write_frame(f):
            with self._lock:
                self._wrote_at = now = time.monotonic()  # the write may be slow
                self._sent_at[f.tx] = now
                self._sent_at.pop(f.tx - 64, None)
                rto = self._rto()
                wait = min(rto * self._backoff, max(rto, self.rtx_cap))
                self._deadline = now + wait * random.uniform(1.0, 1.3)
        else:
            with self._lock:
                self._owe_now = True  # clipboard busy: try again next poll

    def _build(self, ping: bool) -> Frame:
        self._tx += 1
        self._owe_now = self._owe_later = False
        flags, seq, payload = F_ACK, 0, b""
        if self.state == SYN_SENT:
            flags = F_SYN
        elif self.state == SYN_RCVD:
            flags |= F_SYN
        else:
            cur = self._cur
            if cur is not None:
                cur.first_tx = cur.first_tx or self._tx
                seq, payload = cur.seq, cur.payload
                flags |= cur.flags
            if ping:
                flags |= F_PING
            if len(self._in) >= self.recv_buffer:
                flags |= F_HOLD
                self._told_hold = True
        return Frame(flags=flags, src=self.role, session=self.session, seq=seq,
                     ack=self.rcv_nxt, tx=self._tx, echo=self._peer_tx,
                     payload=payload)

    def _send_rst(self):
        """Tell the peer it's over, rewriting the RST if a frame the peer had
        already under way replaces it."""
        if self.state == LISTEN:
            return
        end = time.monotonic() + RST_LINGER
        write = True
        while time.monotonic() < end:
            if write:
                self._tx += 1
                write = not self._write_frame(Frame(
                    flags=F_RST | F_ACK, src=self.role, session=self.session,
                    ack=self.rcv_nxt, tx=self._tx, echo=self._peer_tx,
                    payload=(self._rst_reason or "").encode("utf-8")[:500]))
            time.sleep(self.poll)
            f = self._read_frame(force=False)
            if f is not None:
                if f.flags & F_RST:
                    return
                write = write or f.session >> 32 == self.session >> 32


# --------------------------------------------------------------------------
# In-memory transport for tests: a single shared slot with last-writer-wins
# semantics, modelling a real clipboard.
# --------------------------------------------------------------------------
class SharedSlot:
    def __init__(self):
        self._lock = threading.Lock()
        self._text = None
        self._token = 0

    def read(self):
        with self._lock:
            return self._text

    def write(self, text):
        with self._lock:
            self._text = text
            self._token += 1

    def token(self):
        with self._lock:
            return self._token


class InMemoryTransport(Transport):
    def __init__(self, slot: SharedSlot):
        self.slot = slot

    def read(self):
        return self.slot.read()

    def write(self, text):
        self.slot.write(text)

    def token(self):
        return self.slot.token()
