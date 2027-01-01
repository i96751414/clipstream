"""The protocol's state machine: what a received frame means, what to write next.

No threads, clocks, clipboard access or locking in here: time is passed in, and
`Connection` calls everything with its lock held. See ``stream.py`` for the
overview and ``frame.py`` for the wire format.
"""

from __future__ import annotations

import enum
import math
import secrets
import struct
from typing import Optional

from .buffers import ReceiveBuffer, SendBuffer
from .frame import (
    F_ACK, F_DATA, F_FIN, F_HOLD, F_HUNG, F_PING, F_RST, F_SYN,
    Frame, OPT_SERVICE, OPT_YIELD, ROLE_ACTIVE, ROLE_PASSIVE, pack_options, pack_segments,
    unpack_options,
)
from .pacing import (
    CALM, MAX_MAX_POLL, AckDelay, FrameSpacing, RewriteLimit, adaptive_poll, worthwhile,
)
from .sizing import SMALL
from .timer import RetransmitTimer
from .util import printable

ANSWER_TIMEOUT = 30.0        # stop repeating a SYN-ACK nobody answers after this
TOO_LARGE = 10.0             # a frame that takes longer than this to arrive may never do
GIVE_WAY = 0.3               # or a round trip: enough for a frame of the other side to come
HOLD_PROBE = 2.0             # probe a full peer after this long without news
MAX_SERVICE = 64             # bytes of the name of a service
REPLACED = 16                # timeouts, after ``io_timeout``, that a peer which may have
                             # restarted has to answer our probe


_SECONDS = struct.Struct(">d")


class State(enum.Enum):
    LISTEN = enum.auto()       # passive, no peer yet
    SYN_SENT = enum.auto()     # active, waiting for SYN-ACK
    SYN_RCVD = enum.auto()     # passive, SYN seen but peer not proven alive
    ESTABLISHED = enum.auto()
    CLOSED = enum.auto()


class Due(enum.Enum):
    """Is it time to write a frame?"""
    NOTHING = enum.auto()
    NOW = enum.auto()          # we have news for the peer
    REPEAT = enum.auto()       # the peer hasn't answered in time


class Protocol:
    """One end of a connection. ``error`` is set once it has failed; if
    ``rst_reason`` is set, the peer still has to be told."""

    def __init__(self, active: bool, send: SendBuffer, recv: ReceiveBuffer,
                 timer: RetransmitTimer, idle_timeout: Optional[float], linger: float,
                 io_timeout: float, rewrite_pause: float,
                 service: str = "", expects: str = "", keep_copy: Optional[float] = 0) -> None:
        self.role = ROLE_ACTIVE if active else ROLE_PASSIVE
        # high half: the active peer's nonce; low half: the passive peer's
        self.session = (secrets.randbelow(0xFFFFFFFF) + 1) << 32 if active else 0
        self.state = State.SYN_SENT if active else State.LISTEN
        self.error: Optional[str] = None
        self.rst_reason: Optional[str] = None
        options = {}
        if service:
            options[OPT_SERVICE] = service.encode()
        self._keep_copy = math.inf if keep_copy is None else keep_copy
        if keep_copy != 0:
            options[OPT_YIELD] = _SECONDS.pack(self._keep_copy)
        self._options = pack_options(options)
        self._expects = expects
        self.refused: Optional[str] = None   # why we refused a peer, if we did
        self._refusal: Optional[Frame] = None  # its SYN, until we have told it

        self.send = send
        self.recv = recv
        self.timer = timer
        self._idle_timeout = idle_timeout or None
        self._keepalive = min(10.0, idle_timeout / 4) if idle_timeout else None
        self._linger = linger
        self._io_timeout = io_timeout    # how long the peer's clipboard may be busy
        self._ack_delay = AckDelay()
        self._rewrites = RewriteLimit(rewrite_pause)
        self._spacing = FrameSpacing(timer.poll)
        self._gave_way = False       # we wait, or have waited, as a read hung,
        self._quiet_until = 0.0      # until then

        # what we owe the peer
        self._owe_now = active           # write a frame at once (SYN, ACK, ...)
        self._owe_later = False          # ... when the retransmit timer fires

        self._echo = 0                   # the newest frame of ours that the peer has read
        self._tx = 0                     # number of the last frame we built
        self._peer_tx = 0                # ... and of the newest from the peer
        self._last_heard = 0.0
        self.copied_at: Optional[float] = None  # see `FrameLink`
        self._yield_for = 0.0            # how long we leave that alone while idle, as agreed
        self._yielded_at = 0.0           # when we last did
        self._syn_at = 0.0               # when the newest SYN came
        self._rival = False              # another peer wants to connect, and ours has
                                         # been silent since
        self._probed_at: Optional[float] = None  # when we first asked it after that
        self._closed_at: Optional[float] = None
        self._busy_at: Optional[float] = None  # when there last was something to do, or
                                         # None if there is right now
        self._away_until = 0.0           # the peer may have looked less often, and not noticed
                                         # our frame yet
        self._repeat_gap = 0.0           # longest wait for a repeated frame since
        self._fin_after_eof = False      # every frame with our FIN acks theirs

    # -- status ---------------------------------------------------------------
    @property
    def connecting(self) -> bool:
        return self.state in (State.LISTEN, State.SYN_SENT, State.SYN_RCVD)

    @property
    def closed_cleanly(self) -> bool:
        """Both streams were completely delivered."""
        return self._closed_at is not None

    def linger_time(self) -> float:
        """How long to keep answering a peer that may have missed our last ACK.
        It retries at intervals that double, plus up to 30% jitter."""
        return min(max(self._linger, 3 * self.timer.timeout(), 3 * self._repeat_gap), 5.0)

    def finished(self, now: float) -> bool:
        """True once there is nothing left to do for either side."""
        if self.error is not None:
            return self.rst_reason is None
        if self.state != State.CLOSED or self._owe_now:
            return False
        assert self._closed_at is not None  # set by _set_closed()
        # We only know the peer got our last ACK if our own FIN carried it.
        return self._fin_after_eof or now - self._closed_at > self.linger_time()

    # -- events ---------------------------------------------------------------
    def fail(self, msg: str, tell_peer: bool = True) -> None:
        if self.error is None:
            self.error = msg
            if tell_peer:
                self.rst_reason = msg

    def data_queued(self, now: float) -> bool:
        """The app has something, or more, to send -> True if that should be noticed at once."""
        first = self.send.data_added(now)
        if not self.send.filling:  # else the app only makes up for what is being taken
            self._ack_delay.data_queued(now)
        return first and self.state == State.ESTABLISHED and self.send.flight is None

    def data_read(self) -> bool:
        """The app has read from the receive buffer -> True if the peer should
        hear about it now."""
        if not self.recv.reopened():
            return False
        self._owe_now = True  # window update
        self._busy_at = None  # it has probably been waiting to send more
        return True

    def abort(self, reason: str) -> None:
        """Drop the connection because our side says so."""
        if self.state != State.CLOSED and self.error is None:
            self.error = f"connection aborted: {reason}"
            self.rst_reason = reason

    def shut_down(self) -> None:
        """Tell the peer we're leaving, unless everything is done already."""
        if self.state != State.CLOSED and self.rst_reason is None:
            self.rst_reason = "peer shut down"

    def check_alive(self, now: float) -> bool:
        """Fail if the peer has been silent for too long -> False if so."""
        if self.state != State.ESTABLISHED:
            return True
        if (self._probed_at is not None and now - self._probed_at
                > self._io_timeout + REPLACED * self.timer.timeout()):
            self.fail("peer restarted with a new connection")
            return False
        if self.yielding(now):
            self._yielded_at = now
        if self._idle_timeout and self._silence(now) > self._idle_timeout:
            self.fail(f"no response from peer for {self._idle_timeout:g}s"
                      + self._size_hint(now))
            return False
        return True

    def yielding(self, now: float) -> bool:
        """True while we leave what someone has copied on the clipboard, as we have nothing
        to send. The peer does the same, so its silence means nothing then."""
        s = self.send
        return (self.copied_at is not None and now - self.copied_at < self._yield_for
                and self.state == State.ESTABLISHED
                and s.flight is None and not s.has_unsent
                and not (s.closing or self.recv.eof))  # else one side waits for the end

    def quiet(self, now: float) -> float:
        """For how many seconds nothing has happened that a program would wait for, so that
        the peer's next frame may be noticed a little later. 0 while we expect an answer."""
        s = self.send
        waits = self.state in (State.LISTEN, State.ESTABLISHED) or self._unanswered(now)
        if (self._busy_at is None or not waits or s.flight is not None or s.has_unsent
                or s.closing or self.recv.eof or self._refusal is not None):
            if self._busy_at is not None and now - self._busy_at > CALM:
                self._away_until = now + adaptive_poll(0.0, MAX_MAX_POLL, now - self._busy_at)
            self._busy_at = now
        # Checking whether the peer is still there is no reason to go on looking often.
        waiting = self._owe_now or self._owe_later or self._ping_due(now)
        return 0.0 if waiting else now - self._busy_at

    def _unanswered(self, now: float) -> bool:
        """True if the SYN we answered was probably left by a peer that died."""
        return self.state == State.SYN_RCVD and now - self._syn_at > ANSWER_TIMEOUT

    def _silence(self, now: float) -> float:
        """How long the peer has been silent although it should have said something."""
        return now - max(self._last_heard, self._yielded_at)

    def frame_written(self, f: Frame, ok: bool, now: float) -> None:
        if f.flags & F_RST:  # a refusal
            if ok:
                self._refusal = None
        elif ok:
            # Once the peer has ended its stream, it only waits a moment for a repeat of
            # our FIN, and it can't know our timeout. See linger_time().
            self.timer.frame_sent(f.tx, now, prompt=bool(f.flags & F_FIN) and self.recv.eof,
                                  at_least=self.send.size.patience(len(f.payload)))
            if self.send.flight is not None and not self.send.flight.since:
                self.send.flight.since = now
            if self._rival and self._probed_at is None:
                self._probed_at = now
        else:
            self._owe_now = True  # clipboard busy: try again next poll

    # -- inbound --------------------------------------------------------------
    def wants_data(self, f: Frame) -> bool:
        """True if ``f`` may carry the segment we are waiting for."""
        return (bool(f.flags & F_DATA) and f.seq <= self.recv.next_seq
                and f.session == self.session and f.tx > self._peer_tx)

    def on_frame(self, f: Frame, data: Optional[list[bytes]], now: float) -> None:
        """Handle a frame from the peer; ``data`` are its unpacked segments, without those
        that we have, if `wants_data`."""
        if self.error is not None:
            return
        same_peer = f.session >> 32 == self.session >> 32
        if self.role == ROLE_PASSIVE and f.flags & F_SYN and not f.flags & F_ACK:
            self._on_syn(f, same_peer, now)
        elif self.state == State.LISTEN:
            pass  # only a SYN can start a connection
        elif (self.state in (State.SYN_SENT, State.SYN_RCVD)
                and f.flags & F_RST and same_peer):
            self._on_refused(f)
        elif self.state == State.SYN_SENT:
            if same_peer and f.flags & F_SYN and f.session & 0xFFFFFFFF:
                self._on_syn_ack(f, now)
        elif f.session == self.session and f.tx > self._peer_tx:
            self._on_peer_frame(f, data, now)
        # else: another connection, or an old frame resurfacing

    def _on_syn(self, f: Frame, same_peer: bool, now: float) -> None:
        # A stale SYN can sit on the clipboard long after its author gave up. So
        # until the peer proves it is alive by answering our SYN-ACK, any newer
        # SYN replaces the session, and nothing but a SYN can start one.
        if self.state in (State.LISTEN, State.SYN_RCVD):
            if why := self._misfit(f):
                # Go on listening: it may only be left behind, or a mistake that the user
                # is about to correct.
                self.refused, self._refusal = why, f
                return
            self._refusal = None
            if self.state == State.LISTEN or not same_peer:
                self.session = f.session | (secrets.randbelow(0xFFFFFFFF) + 1)
                self.state = State.SYN_RCVD
                self.timer.reset_backoff()
                self._peer_tx = 0
                self._agree(f)
            if f.tx > self._peer_tx:
                self._peer_tx = f.tx
                self._syn_at = now
                self._owe_now = True
                self._rewrites.peer_heard()
        elif self.state == State.ESTABLISHED and not same_peer:
            # Our peer may have restarted. But this can also be an old frame, or
            # someone else who can't know of us, so see if ours still answers.
            if not self._rival:
                self._rival = True
                self._owe_now = True
                self.timer.reset_backoff()

    def _agree(self, f: Frame) -> None:
        """Do what the peer that sent this SYN or SYN-ACK does too."""
        value = unpack_options(f.payload).get(OPT_YIELD, b"")
        theirs = _SECONDS.unpack(value)[0] if len(value) == _SECONDS.size else 0.0
        self._yield_for = min(theirs, self._keep_copy)  # NaN, too, means not at all

    def _misfit(self, f: Frame) -> Optional[str]:
        """What is wrong with the service of the peer that sent this SYN or SYN-ACK, to be
        read on either side."""
        theirs = unpack_options(f.payload).get(OPT_SERVICE)
        if not (theirs and self._expects) or theirs == self._expects.encode():
            return None  # one that gives no name doesn't care
        return (f"expected '{self._expects}' on the other side, "
                f"but found '{printable(theirs[:MAX_SERVICE])}'")

    def _on_refused(self, f: Frame) -> None:
        if self.role == ROLE_PASSIVE and f.session != self.session:
            self.state, self.session = State.LISTEN, 0  # it gave up waiting for us
            self._owe_now = False
        else:  # if we are the passive side, our peer was connected, but not for long
            self.fail(self._rst_text(f), tell_peer=False)

    def _size_hint(self, now: float) -> str:
        """For the message if the connection is lost while a frame larger than any before
        wasn't read. Some links drop large texts; the peer then hears nothing from us."""
        flight = self.send.flight
        if (flight is None or not 0 < self._echo < flight.first_tx
                or now - flight.first_at < TOO_LARGE or flight.payload <= self.send.size.works):
            return ""
        return (f"; a frame with {flight.payload // 1024} KiB of data, more than any before,"
                " never arrived: if the link has a limit for texts, use a smaller mtu")

    def _on_syn_ack(self, f: Frame, now: float) -> None:
        self.session = f.session
        if why := self._misfit(f):
            self.fail(why)
            return
        self._agree(f)
        self.state = State.ESTABLISHED
        self._heard(f, now)
        self._owe_now = True  # third leg of the handshake
        self._ack_delay.connected(now)
        self.timer.frame_answered(f.echo, now)

    def _on_peer_frame(self, f: Frame, data: Optional[list[bytes]], now: float) -> None:
        """A new frame of this connection, after the peer's handshake."""
        self._heard(f, now)
        if f.flags & F_RST:
            self._on_rst(f, now)
            return
        if f.flags & F_SYN:
            self._owe_now = True  # our third leg was lost
            return
        if self.state == State.SYN_RCVD:
            self.state = State.ESTABLISHED
            self.timer.frame_answered(f.echo, now)

        self.send.peer_hold = bool(f.flags & F_HOLD)
        if f.flags & F_PING:
            self._owe_now = True

        flight = self.send.flight
        if self.send.acknowledge(f.ack, now):
            self.timer.data_acked = self.send.bytes_acked > 0
            if flight is not None and f.echo >= flight.first_tx:
                self.timer.frame_answered(f.echo, now)
        elif flight is not None and f.echo >= flight.first_tx:
            flight.unanswered, flight.since = 0, now  # it has arrived, but the peer is full

        if f.flags & F_DATA:
            self._busy_at = now
        if data:
            self._owe_now = True
            if not (self.recv.refuses_data and any(data)):  # else say again that we are full,
                self.recv.accept(data, fin=bool(f.flags & F_FIN))  # but not that we have it
                self._ack_delay.segment_accepted(now, last=self.recv.eof)
        elif data is not None:
            self._on_duplicate(now)

        if self.state != State.CLOSED and self.recv.eof and self.send.fin_acked:
            self._set_closed(now)

    def _on_duplicate(self, now: float) -> None:
        # Our ACK was lost, or is still on its way if we wrote it less than a
        # round trip ago; then only repeat it if needed.
        if self.state != State.CLOSED and self.timer.answer_pending(now):
            self._owe_later = True
        else:
            self._owe_now = True
        if self._closed_at is not None:
            self._repeat_gap = max(self._repeat_gap, now - self._closed_at)
            self._closed_at = now  # peer still closing: keep lingering

    def _on_rst(self, f: Frame, now: float) -> None:
        if self.state == State.CLOSED:
            return
        if self.recv.eof and not self.send.has_undelivered:
            self._set_closed(now)  # nothing was lost in either direction
            self._fin_after_eof = True
        else:
            self.fail(self._rst_text(f) + self._size_hint(now), tell_peer=False)

    def _heard(self, f: Frame, now: float) -> None:
        self._peer_tx = f.tx
        self._last_heard = now
        self._rival, self._probed_at = False, None
        self._echo = f.echo
        hung = bool(f.flags & F_HUNG)
        self._spacing.peer_heard(f.echo, hung, self.timer.trip, self.timer.srtt or 0.0)
        if hung:
            self._answers_were_late()
        self._rewrites.peer_heard()
        self._gave_way, self._quiet_until = False, 0.0
        self.timer.reset_backoff()

    def _set_closed(self, now: float) -> None:
        self.state = State.CLOSED
        self._closed_at = now

    @staticmethod
    def _rst_text(f: Frame) -> str:
        why = printable(f.payload[:500])
        return "connection reset by peer" + (f": {why}" if why else "")

    # -- outbound -------------------------------------------------------------
    def reply_wait(self, now: float) -> float:
        """How long to hold back the ACK of the segment just received, or the end of the
        handshake, for the app to add something. See `AckDelay`. For a `LateSource` that is the
        longest: ask it too. Something that waits already is no reason not to, as what
        comes until then still goes along with it."""
        s = self.send
        if (self.state != State.ESTABLISHED or self.error is not None
                or s.closing or s.peer_hold or s.flight is not None):
            return 0.0
        if s.late:
            wait = self._ack_delay.longest(now)
        else:
            wait = 0.0 if s.has_unsent else self._ack_delay.left(now)
        return worthwhile(wait, self.timer.srtt)

    def answer_wait(self, now: float) -> float:
        """The same once we wait, and the app may have sent some of its answer."""
        return 0.0 if self.send.closing else self._ack_delay.left(now)

    def read_hung(self, now: float) -> None:
        """Reading what may be a frame took seconds, and failed. Perhaps both sides have
        written at the same time, and each now waits for the other's text. Both give up at the
        same time too, so don't write again at the same time: the active side goes first. It
        has to do so at once, or both would only read, and hang, again."""
        self._spacing.read_hung(self.timer.trip, self.timer.srtt or 0.0)
        self._answers_were_late()
        if self.role == ROLE_ACTIVE:
            self._owe_now = self._owe_now or self.send.flight is not None
            return
        self._gave_way = not self._gave_way
        if self._gave_way:
            self._quiet_until = now + max(GIVE_WAY, self.timer.trip or 0.0)

    def gives_way(self, now: float) -> bool:
        """Leave the clipboard alone for now: see `read_hung`."""
        return now < self._quiet_until

    def _answers_were_late(self) -> None:
        self.timer.read_hung()
        self.send.read_hung()

    def spaced(self, now: float) -> float:
        """For how many seconds more to leave the last frame alone, as the peer may be reading
        it. Replacing it loses nothing, but see `FrameSpacing`."""
        since, pause = now - self.timer.wrote_at, self._spacing.pause
        return pause - since if self._echo < self._tx and 0 <= since < pause else 0.0

    def segment_due(self, ahead: bool, now: float) -> bool:
        """See `SendBuffer.segment_due`."""
        if self.state != State.ESTABLISHED or self.error is not None:
            return False
        if not ahead and self.spaced(now):
            return False  # it can still grow
        return self.send.segment_due(ahead, now, hurry=self._owe_now)

    def add_segment(self, used: int, payload: bytes, packed: bool) -> None:
        # If the peer's stream has ended, it soon stops listening. Until then our FIN may
        # have to be repeated, and a big frame could just be taking long to arrive.
        fin_apart = self.recv.eof and len(payload) > SMALL
        if self.send.add_segment(used, payload, packed, fin_apart):
            self._fin_after_eof = self.recv.eof

    def launch(self, now: float) -> bool:
        """Put the segments that have been added into the next frame, if it is time for one ->
        whether it was."""
        return (not self.spaced(now)
                and self.send.launch(fin_apart=self.recv.eof))

    def frame_due(self, now: float, clobbered: bool) -> Due:
        """``clobbered``: foreign content has replaced a frame on the clipboard since
        the last call. See `RewriteLimit`."""
        if self.error is not None:
            return Due.NOTHING
        if self._refusal is not None:
            return Due.NOW
        if self.state == State.LISTEN:
            return Due.NOTHING
        if self._unanswered(now):
            # Leave the clipboard alone. But a late answer still counts, as a live
            # peer may have got our SYN-ACK.
            return Due.NOTHING
        flight = self.send.flight
        waiting = (flight is not None or self._owe_later or self._ping_due(now)
                   or self.state in (State.SYN_SENT, State.SYN_RCVD))
        self._rewrites.replaced = waiting and (self._rewrites.replaced or clobbered)
        if self.gives_way(now):
            return Due.NOTHING
        news = self._owe_now or (flight is not None and not flight.first_tx)
        if news and not self.spaced(now) or self._rewrites.due(now):
            return Due.NOW
        return Due.REPEAT if waiting and self.timer.expired(now) else Due.NOTHING

    def build_frame(self, due: Due, now: float) -> Frame:
        """The frame to write now. It says everything the peer needs to know."""
        if self._refusal is not None:
            return self._build_refusal(self._refusal)
        if due == Due.REPEAT:
            self.timer.back_off()
        if self._overdue(now):
            self.send.unanswered()
        self._rewrites.frame_built(now)
        self._tx += 1
        self._owe_now = self._owe_later = False
        flags, seq, payload = F_ACK, 0, b""
        if self.state == State.SYN_SENT:
            flags, payload = F_SYN, self._options
        elif self.state == State.SYN_RCVD:
            flags, payload = F_SYN | F_ACK, self._options
        else:
            flight = self.send.flight
            if flight is not None:
                flight.timed = not flight.first_tx  # or it may answer either of them
                if flight.timed:
                    flight.first_tx, flight.first_at = self._tx, now
                segments = self.send.in_flight()
                seq = segments[0].seq
                payload = pack_segments((s.packed, s.payload) for s in segments)
                flags |= F_DATA | (F_FIN if segments[-1].fin else 0)
            if self._ping_due(now):
                flags |= F_PING
            if self.recv.is_full:
                flags |= F_HOLD
                self.recv.told_hold = True
            if self._spacing.telling:
                flags |= F_HUNG
                self._spacing.told(self._tx)
        return self._frame(flags, seq, payload)

    def _overdue(self, now: float) -> bool:
        """True if the frame in flight should have been answered by now. The timer can't tell, as
        it starts over with each write, and something may replace our frames all the time."""
        flight = self.send.flight
        if flight is None or not flight.since:
            return False
        wait = max(self.timer.timeout(), self.send.size.patience(flight.payload))
        since = max(flight.since, self._away_until)
        return now - since >= wait * (2 if flight.unanswered else 1)

    def build_rst(self) -> Frame:
        self._tx += 1
        return self._frame(F_RST | F_ACK, 0,
                           (self.rst_reason or "").encode("utf-8", "replace")[:500])

    def _build_refusal(self, syn: Frame) -> Frame:
        self._tx += 1
        return Frame(flags=F_RST | F_ACK, src=self.role, session=syn.session, tx=self._tx,
                     echo=syn.tx, payload=(self.refused or "").encode())

    def _frame(self, flags: int, seq: int, payload: bytes) -> Frame:
        return Frame(flags=flags, src=self.role, session=self.session, seq=seq,
                     ack=self.recv.next_seq, tx=self._tx, echo=self._peer_tx,
                     payload=payload)

    def _ping_due(self, now: float) -> bool:
        if self.state != State.ESTABLISHED:
            return False
        if self._rival:
            return True
        if self.send.peer_hold and self.send.has_unsent:
            return now - self._last_heard >= HOLD_PROBE
        return self._keepalive is not None and self._silence(now) >= self._keepalive
