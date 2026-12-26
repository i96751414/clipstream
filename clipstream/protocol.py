"""The protocol's state machine: what a received frame means, what to write next.

No threads, clocks, clipboard access or locking in here: time is passed in, and
`Connection` calls everything with its lock held. See ``stream.py`` for the
overview and ``frame.py`` for the wire format.
"""

from __future__ import annotations

import enum
import secrets
from typing import Optional

from .buffers import ReceiveBuffer, SendBuffer
from .frame import (
    F_ACK, F_DATA, F_FIN, F_HOLD, F_PING, F_RST, F_SYN,
    Frame, OPT_SERVICE, ROLE_ACTIVE, ROLE_PASSIVE, pack_options, unpack_options,
)
from .timer import RetransmitTimer

ANSWER_TIMEOUT = 30.0        # stop repeating a SYN-ACK nobody answers after this
SMALL = 4096                 # payload of a frame that arrives about as fast as an ACK
TOO_LARGE = 10.0             # a frame that takes longer than this to arrive may never do
HOLD_PROBE = 2.0             # probe a full peer after this long without news
REPLY_WAIT = 0.01            # hold back an ACK this long for the app's answer
FREE_REWRITES = 8            # of replaced frames at once, if the peer stays silent
FIRST_PAUSE = 0.01           # before the next one. Then it doubles each time
STUCK = 3.0                  # losses alone rarely delay a frame this long, if a round trip
                             # is much shorter. A hung read of the clipboard does: it is
                             # only given up after 5 s
PROMPT = 3                   # so many such frames in a row that arrived in time mean that
                             # the next one that doesn't was just lost
MAX_SERVICE = 64             # bytes of the name of a service
REPLACED = 16                # timeouts, after ``io_timeout``, that a peer which may have
                             # restarted has to answer our probe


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
                 service: str = "", expects: str = ""):
        self.role = ROLE_ACTIVE if active else ROLE_PASSIVE
        # high half: the active peer's nonce; low half: the passive peer's
        self.session = (secrets.randbelow(0xFFFFFFFF) + 1) << 32 if active else 0
        self.state = State.SYN_SENT if active else State.LISTEN
        self.error: Optional[str] = None
        self.rst_reason: Optional[str] = None
        self._options = pack_options({OPT_SERVICE: service.encode()} if service else {})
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
        self._rewrite_pause = rewrite_pause

        # what we owe the peer
        self._owe_now = active           # write a frame at once (SYN, ACK, ...)
        self._owe_later = False          # ... when the retransmit timer fires

        self._clobbered = False          # foreign content replaced a frame, and we are
                                         # still waiting for an answer
        self._rewrites = 0               # written because of that, since the peer's last frame
        self._rewrite_from = 0.0         # don't write only because of that before then

        self._largest = SMALL            # payload that is known to arrive
        self._echo = 0                   # the newest frame of ours that the peer has read
        self._hasty_tx = 0               # one with data that replaced another too soon,
        self._hasty_at = 0.0             # and when; not read yet
        self._prompt = 0                 # such frames in a row that didn't get stuck
        self._pause = 0.0                # leave this much time in between, as such a
                                         # frame got stuck

        self._tx = 0                     # number of the last frame we built
        self._peer_tx = 0                # ... and of the newest from the peer
        self._last_heard = 0.0
        self._syn_at = 0.0               # when the newest SYN came
        self._rival = False              # another peer wants to connect, and ours has
                                         # been silent since
        self._probed_at: Optional[float] = None  # when we first asked it after that
        self._closed_at: Optional[float] = None
        self._repeat_gap = 0.0           # longest wait for a repeated frame since
        self._fin_after_eof = False      # every frame with our FIN acks theirs
        self._accepted_at: Optional[float] = None  # when the newest segment came
        self._queued_at = 0.0            # when the app last added data to send
        self._replies = 2                # segments in a row that the app answered
                                         # completely within REPLY_WAIT
        self._ack_by = 0.0               # until then, an ACK may wait for app data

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
    def fail(self, msg: str, tell_peer: bool = True):
        if self.error is None:
            self.error = msg
            if tell_peer:
                self.rst_reason = msg

    def data_queued(self, now: float):
        """The app has something, or more, to send."""
        self._queued_at = now
        self.send.data_added(now)

    def data_read(self) -> bool:
        """The app has read from the receive buffer -> True if the peer should
        hear about it now."""
        if not self.recv.reopened():
            return False
        self._owe_now = True  # window update
        return True

    def abort(self, reason: str):
        """Drop the connection because our side says so."""
        if self.state != State.CLOSED and self.error is None:
            self.error = f"connection aborted: {reason}"
            self.rst_reason = reason

    def shut_down(self):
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
        if self._idle_timeout and now - self._last_heard > self._idle_timeout:
            self.fail(f"no response from peer for {self._idle_timeout:g}s"
                      + self._size_hint(now))
            return False
        return True

    def frame_written(self, f: Frame, ok: bool, now: float):
        if f.flags & F_RST:  # a refusal
            if ok:
                self._refusal = None
        elif ok:
            # Once the peer has ended its stream, it only waits a moment for a repeat of
            # our FIN, and it can't know our timeout. See linger_time().
            self.timer.frame_sent(f.tx, now, prompt=bool(f.flags & F_FIN) and self.recv.eof)
            if self._rival and self._probed_at is None:
                self._probed_at = now
        else:
            self._owe_now = True  # clipboard busy: try again next poll
            if self._hasty_tx == f.tx:
                self._hasty_tx = 0

    # -- inbound --------------------------------------------------------------
    def wants_data(self, f: Frame) -> bool:
        """True if ``f`` carries the segment we are waiting for."""
        return (bool(f.flags & F_DATA) and f.seq == self.recv.next_seq
                and f.session == self.session)

    def on_frame(self, f: Frame, data: Optional[bytes], now: float):
        """Handle a frame from the peer; ``data`` is its unpacked segment if
        `wants_data`."""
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

    def _on_syn(self, f: Frame, same_peer: bool, now: float):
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
            if f.tx > self._peer_tx:
                self._peer_tx = f.tx
                self._syn_at = now
                self._owe_now = True
                self._rewrites, self._rewrite_from = 0, 0.0
        elif self.state == State.ESTABLISHED and not same_peer:
            # Our peer may have restarted. But this can also be an old frame, or
            # someone else who can't know of us, so see if ours still answers.
            if not self._rival:
                self._rival = True
                self._owe_now = True
                self.timer.reset_backoff()

    def _misfit(self, f: Frame) -> Optional[str]:
        """What is wrong with the service of the peer that sent this SYN or SYN-ACK, to be
        read on either side."""
        theirs = unpack_options(f.payload).get(OPT_SERVICE)
        if not (theirs and self._expects) or theirs == self._expects.encode():
            return None  # one that gives no name is an older version, or doesn't care
        name = "".join(c if c.isprintable() else "?"
                       for c in theirs[:MAX_SERVICE].decode("utf-8", "replace"))
        return f"expected '{self._expects}' on the other side, but found '{name}'"

    def _on_refused(self, f: Frame):
        if self.role == ROLE_PASSIVE and f.session != self.session:
            self.state, self.session = State.LISTEN, 0  # it gave up waiting for us
            self._owe_now = False
        else:  # if we are the passive side, our peer was connected, but not for long
            self.fail(self._rst_text(f), tell_peer=False)

    def _size_hint(self, now: float) -> str:
        """For the message if the connection is lost while a frame larger than any before
        wasn't read. Some links drop large texts; the peer then hears nothing from us."""
        cur = self.send.current
        if (cur is None or not 0 < self._echo < cur.first_tx or now - cur.first_at < TOO_LARGE
                or len(cur.payload) <= self._largest):
            return ""
        return (f"; a frame with {len(cur.payload) // 1024} KiB of data, more than any before,"
                " never arrived: if the link has a limit for texts, use a smaller mtu")

    def _on_syn_ack(self, f: Frame, now: float):
        self.session = f.session
        if why := self._misfit(f):
            self.fail(why)
            return
        self.state = State.ESTABLISHED
        self._heard(f, now)
        self._owe_now = True  # third leg of the handshake
        self._ack_by = now + REPLY_WAIT  # can go with the first data
        self.timer.frame_answered(f.echo, now)

    def _on_peer_frame(self, f: Frame, data: Optional[bytes], now: float):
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

        acked = self.send.acknowledge(f.ack)
        if acked is not None:
            self._largest = max(self._largest, len(acked.payload))
            self.timer.data_acked = self.send.bytes_acked > 0
            if f.echo >= acked.first_tx:
                self.timer.frame_answered(f.echo, now)

        if f.flags & (F_DATA | F_FIN):
            if f.seq == self.recv.next_seq and f.flags & F_DATA and self.recv.refuses_data:
                self._owe_now = True  # say again that we are full, but not that we have it
            elif f.seq == self.recv.next_seq:
                self.recv.accept(data, fin=bool(f.flags & F_FIN))
                self._owe_now = True
                if self._accepted_at is not None:  # how was it the last time?
                    took = self._queued_at - self._accepted_at
                    self._replies = self._replies + 1 if 0 <= took <= REPLY_WAIT else 0
                self._accepted_at = now
                likely = self._replies >= 2 or self.recv.eof    # the app may close as well
                self._ack_by = now + REPLY_WAIT if likely else 0.0
            elif f.seq < self.recv.next_seq:
                self._on_duplicate(now)

        if self.state != State.CLOSED and self.recv.eof and self.send.fin_acked:
            self._set_closed(now)

    def _on_duplicate(self, now: float):
        # Our ACK was lost, or is still on its way if we wrote it less than a
        # round trip ago; then only repeat it if needed.
        if self.state != State.CLOSED and self.timer.answer_pending(now):
            self._owe_later = True
        else:
            self._owe_now = True
        if self._closed_at is not None:
            self._repeat_gap = max(self._repeat_gap, now - self._closed_at)
            self._closed_at = now  # peer still closing: keep lingering

    def _on_rst(self, f: Frame, now: float):
        if self.state == State.CLOSED:
            return
        if self.recv.eof and not self.send.has_undelivered:
            self._set_closed(now)  # nothing was lost in either direction
            self._fin_after_eof = True
        else:
            self.fail(self._rst_text(f) + self._size_hint(now), tell_peer=False)

    def _heard(self, f: Frame, now: float):
        self._peer_tx = f.tx
        self._last_heard = now
        self._rival, self._probed_at = False, None
        self._echo = f.echo
        if 0 < self._hasty_tx <= f.echo:
            srtt = self.timer.srtt or 0.0
            stuck = now - self._hasty_at > max(STUCK, 4 * srtt)
            if stuck and self._prompt < PROMPT:
                # Half a round trip is enough if both directions take as long. Don't let the
                # pause follow srtt: that includes the peer's pauses, and its follow ours.
                self._pause = min(self._pause + srtt / 2, srtt)
            self._prompt = 0 if stuck else self._prompt + 1
            self._hasty_tx = 0
        self._rewrites, self._rewrite_from = 0, 0.0
        self.timer.reset_backoff()

    def _set_closed(self, now: float):
        self.state = State.CLOSED
        self._closed_at = now

    @staticmethod
    def _rst_text(f: Frame) -> str:
        why = f.payload[:500].decode("utf-8", "replace")
        why = "".join(c if c.isprintable() else "?" for c in why)
        return "connection reset by peer" + (f": {why}" if why else "")

    # -- outbound -------------------------------------------------------------
    def reply_wait(self, now: float) -> float:
        """How long to hold back the ACK of the segment just received, as the app may
        answer it at once and one frame can carry both. The same goes for the end of the
        handshake, as most apps that connect have something to send, and after the end
        of the peer's stream, as the app may then close too.

        Otherwise only if the app did so the last two times, and completely: if a part
        comes later, as when a shell echoes a command before its output, it does better
        if the ACK goes first. Then all of the answer fits in the next frame. With the
        first part in this one, the rest would have to wait for a round trip. (Twice,
        because of the one that gets such an answer: it replies to every other frame, the
        last part.)"""
        s = self.send
        if (self.state != State.ESTABLISHED or self.error is not None
                or s.closing or s.peer_hold or s.current is not None or s.has_unsent):
            return 0.0
        return max(0.0, self._ack_by - now)

    def _too_soon(self, now: float, pause: float) -> bool:
        """True if a frame written now replaces one we wrote less than ``pause`` ago, which
        the peer may be reading. It loses nothing, but on some links such a read hangs for
        seconds: with RDP, the text is only fetched when a program asks for it."""
        return self._echo < self._tx and 0 <= now - self.timer.wrote_at < pause

    def segment_due(self, ahead: bool, now: float) -> bool:
        """See `SendBuffer.segment_due`."""
        if self.state != State.ESTABLISHED or self.error is not None:
            return False
        if not ahead and self._too_soon(now, self._pause):
            return False  # it can still grow
        return self.send.segment_due(ahead, now, hurry=self._owe_now)

    def add_segment(self, used: int, payload: bytes, flags: int):
        # If the peer's stream has ended, it soon stops listening. Until then our FIN may
        # have to be repeated, and a big frame could just be taking long to arrive.
        fin_apart = self.recv.eof and len(payload) > SMALL
        if self.send.add_segment(used, payload, flags, fin_apart):
            self._fin_after_eof = self.recv.eof

    def frame_due(self, now: float, clobbered: bool) -> Due:
        """``clobbered``: foreign content has replaced a frame on the clipboard since
        the last call. Then rewrite it at once, but not all the time if a program does
        that to every frame and the peer doesn't answer any more."""
        if self.error is not None:
            return Due.NOTHING
        if self._refusal is not None:
            return Due.NOW
        if self.state == State.LISTEN:
            return Due.NOTHING
        if self.state == State.SYN_RCVD and now - self._syn_at > ANSWER_TIMEOUT:
            # Probably left by a peer that died: leave the clipboard alone. But a
            # late answer still counts, as a live peer may have got our SYN-ACK.
            return Due.NOTHING
        cur = self.send.current
        waiting = (cur is not None or self._owe_later or self._ping_due(now)
                   or self.state in (State.SYN_SENT, State.SYN_RCVD))
        self._clobbered = waiting and (self._clobbered or clobbered)
        news = self._owe_now or (cur is not None and not cur.first_tx)
        if (news and not self._too_soon(now, self._pause)
                or self._clobbered and now >= self._rewrite_from):
            return Due.NOW
        return Due.REPEAT if waiting and self.timer.expired(now) else Due.NOTHING

    def build_frame(self, due: Due, now: float) -> Frame:
        """The frame to write now. It says everything the peer needs to know."""
        if self._refusal is not None:
            return self._build_refusal(self._refusal)
        if due == Due.REPEAT:
            self.timer.back_off()
        elif (not self._hasty_tx and not self._clobbered
                and self.send.current is not None
                and self._too_soon(now, self.timer.srtt or 0.0)):
            self._hasty_tx, self._hasty_at = self._tx + 1, now
        if self._clobbered:
            self._clobbered = False
            self._rewrites += 1
            extra = self._rewrites - FREE_REWRITES
            if extra >= 0:
                self._rewrite_from = now + min(FIRST_PAUSE * 2 ** min(extra, 30),
                                               self._rewrite_pause)
        self._tx += 1
        self._owe_now = self._owe_later = False
        flags, seq, payload = F_ACK, 0, b""
        if self.state == State.SYN_SENT:
            flags, payload = F_SYN, self._options
        elif self.state == State.SYN_RCVD:
            flags, payload = F_SYN | F_ACK, self._options
        else:
            cur = self.send.current
            if cur is not None:
                if not cur.first_tx:
                    cur.first_tx, cur.first_at = self._tx, now
                seq, payload = cur.seq, cur.payload
                flags |= cur.flags
            if self._ping_due(now):
                flags |= F_PING
            if self.recv.is_full:
                flags |= F_HOLD
                self.recv.told_hold = True
        return self._frame(flags, seq, payload)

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
        silent = now - self._last_heard
        if self.send.peer_hold and self.send.has_unsent:
            return silent >= HOLD_PROBE
        return self._keepalive is not None and silent >= self._keepalive
