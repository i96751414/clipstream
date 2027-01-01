"""The engine's parts on their own: no threads, no sleeping."""
import itertools
import struct
import threading
import time
import tracemalloc
import zlib
from unittest import mock

from _util import FAST, Slot, main

from clipstream import segment
from clipstream.buffers import ReceiveBuffer, SendBuffer, SendQueue
from clipstream.encoding import FOR, KNOWN, unwrap, wrap
from clipstream.frame import (
    F_ACK, F_DATA, F_FIN, F_HOLD, F_HUNG, F_PING, F_RST, F_SYN, Frame, OPT_SERVICE,
    OPT_YIELD, ROLE_ACTIVE, pack_options, pack_segments,
)
from clipstream.link import FrameLink, MAX_FRAME
from clipstream.pacing import MORE, REPLY_WAIT, AckDelay, adaptive_poll, worthwhile
from clipstream.protocol import Due, Protocol, State
from clipstream.secure import Cipher
from clipstream.segment import MAX_INFLATE, MAX_MTU, MAX_RAW, SEGMENT, unpack
from clipstream.sizing import CHANGED, FrameSize
from clipstream.stream import Connection
from clipstream.timer import RetransmitTimer
from clipstream.transport import Holds, InMemoryTransport, SharedSlot


def _protocol(active, timeout, size=None, **kw):
    """Unless given a ``size``, each frame has one segment."""
    source = SendQueue(threading.RLock(), 2000)
    return Protocol(active, SendBuffer(100, 1000, source, max_delay=0.01,
                                       size=size or FrameSize(100, 100, 100)),
                    ReceiveBuffer(50), RetransmitTimer(timeout, 8.0, 0.01),
                    idle_timeout=60, linger=1.0, io_timeout=15, rewrite_pause=0.5, **kw)


def _hear(p, f, now):
    """``p`` reads ``f``, as `Connection` does it."""
    data = unpack(f.payload, p.recv.next_seq - f.seq) if p.wants_data(f) else None
    p.on_frame(f, data, now)


def _data(f):
    """-> what the segments in ``f`` hold"""
    return b"".join(unpack(f.payload))


def _tell(src, dst, now, due=Due.NOW):
    """``src`` writes the frame it owes and ``dst`` reads it."""
    assert src.frame_due(now, False) == due
    f = src.build_frame(due, now)
    src.frame_written(f, True, now)
    _hear(dst, f, now)
    return f


def _add(p, data, now):
    """The app sends ``data``."""
    p.send.source.add(memoryview(data))
    p.data_queued(now)


def _segment(p, now, ahead=False):
    """Make the next segment if it is time to. -> its data, or None"""
    raw = None
    if p.segment_due(ahead, now):
        raw = p.send.source.take(1000)
        p.add_segment(len(raw), raw, False)
    p.launch(now)
    return raw


def _put(p, data, now=1.0):
    """Send ``data`` as one segment, whatever its size."""
    p.add_segment(len(data), data, False)
    p.launch(now)


def _queue(p, data, now=0.0):
    _add(p, data, now)
    assert _segment(p, now + 1) is not None


def _connected(timeout=1.0, a_opts=None, b_opts=None):
    a = _protocol(True, timeout, **(a_opts or {}))
    b = _protocol(False, timeout, **(b_opts or {}))
    assert _tell(a, b, 1.0).flags == F_SYN
    assert _tell(b, a, 1.1).flags == F_SYN | F_ACK
    _tell(a, b, 1.2)
    assert a.state == b.state == State.ESTABLISHED and a.session == b.session
    return a, b


def _measured(p, trip):
    """Data has been answered after ``trip`` s."""
    p.timer.srtt, p.timer._from_handshake = trip, False


def test_listener_stops_answering_a_request_nobody_stands_behind():
    b = _protocol(False, 1.0)

    def syn(tx, now, peer=7):
        b.on_frame(Frame(flags=F_SYN, session=peer << 32, tx=tx), None, now)

    def writes(start, end, clobbered=False):
        n = 0
        for now in range(start, end):
            assert b.check_alive(now)
            due = b.frame_due(now, clobbered)
            if due != Due.NOTHING:
                b.frame_written(b.build_frame(due, now), True, now)
                n += 1
        return n

    syn(1, 0)
    assert writes(0, 20) > 3           # its SYN-ACK may get lost
    syn(2, 20)                         # a repeated request proves life
    assert writes(20, 49) > 1
    assert writes(51, 300) == 0
    syn(2, 300); syn(1, 301)           # the same frames, seen again
    assert writes(301, 400) == 0 and writes(400, 410, clobbered=True) == 0
    for tx, peer in ((3, 7), (1, 8)):  # the peer was only slow; another peer
        syn(tx, 500, peer)
        assert writes(500, 501) == 1 and writes(501, 531) > 1 and writes(531, 600) == 0


def test_peer_that_leaves_at_once():
    for gets_answer in (True, False):
        a, b = _protocol(True, 1.0), _protocol(False, 1.0)
        _tell(a, b, 1.0)
        if gets_answer:                 # so it was connected, and b's app has to know
            _tell(b, a, 1.1)
        a.abort("no permission")
        b.on_frame(a.build_rst(), None, 1.2)
        if gets_answer:
            assert b.error and "no permission" in b.error
        else:
            assert b.state == State.LISTEN and b.error is None


def _wants(active, service, expects):
    return _protocol(active, 1.0, service=service, expects=expects)


def test_peer_with_another_service_is_refused():
    b = _wants(False, "recv", "send")
    right = _wants(True, "send", "recv")
    for now in (1.0, 2.0):                            # e.g. left behind, and a new one
        wrong = _wants(True, "pipe", "pipe")
        _tell(wrong, b, now)
        b.frame_written(b.build_frame(Due.NOW, now), False, now)   # clipboard busy
        f = _tell(b, wrong, now + 0.1)
        assert f.flags & F_RST and wrong.rst_reason is None
        assert "'send'" in wrong.error and "'pipe'" in wrong.error and b.refused in wrong.error
        assert b.state == State.LISTEN and b.error is None
        assert b.frame_due(now + 0.2, True) == Due.NOTHING

    _tell(right, b, 3.0)                              # one that fits still connects,
    b.frame_written(b.build_frame(Due.NOW, 3.0), True, 3.0)
    late = _wants(True, "pipe", "pipe")
    _tell(late, b, 3.1)                               # whoever else asks meanwhile
    assert _tell(b, late, 3.1).flags & F_RST and late.error
    assert b.state == State.SYN_RCVD
    _tell(b, right, 5.0, Due.REPEAT)
    _tell(right, b, 5.1)
    assert right.state == b.state == State.ESTABLISHED


def test_which_services_fit():
    def connects(a, b):
        _tell(a, b, 1.0)
        _tell(b, a, 1.1)
        if a.rst_reason:
            b.on_frame(a.build_rst(), None, 1.2)
        assert (a.error is None) == (a.state == State.ESTABLISHED)
        return a.error is None

    for service, expects in (("x", "y"), ("", "y"), ("x", ""), ("", "")):
        # An older peer says nothing, and a program with a protocol of its own may not either.
        assert connects(_wants(True, service, expects), _wants(False, "", ""))
        assert connects(_wants(True, "", ""), _wants(False, service, expects))
        assert connects(_wants(True, service, expects), _wants(False, expects, service))
    assert not connects(_wants(True, "x", ""), _wants(False, "", "y"))
    b = _wants(False, "x", "")
    assert not connects(_wants(True, "", "y"), b)     # only the active side knows, so it
    assert "'y'" in b.error                           # is too late to go on listening


def test_name_of_the_peers_service_is_safe_to_show():
    b = _wants(False, "", "send")
    b.on_frame(Frame(flags=F_SYN, session=7 << 32, tx=1, payload=pack_options(
        {OPT_SERVICE: b"\x1b[31m\xff\n" + b"x" * 5000})), None, 1.0)
    assert b.refused.isprintable() and len(b.refused) < 300


def test_late_answer_still_connects():
    """The peer got our SYN-ACK, so it repeats no SYN, but its answers got lost."""
    a, b = _protocol(True, 1.0), _protocol(False, 1.0)
    _tell(a, b, 1.0)
    _tell(b, a, 1.1)
    assert a.state == State.ESTABLISHED and b.state == State.SYN_RCVD
    _queue(a, b"early", 1.2)
    for now in range(2, 200):          # neither side hears the other
        for p in (a, b):
            assert p.error is None
            due = p.frame_due(now, False)
            if due != Due.NOTHING and now < 50:
                p.frame_written(p.build_frame(due, now), True, now)
            b.check_alive(now)
    _tell(a, b, 200, a.frame_due(200, False))
    assert b.state == State.ESTABLISHED and b.recv.take(None) == b"early"


def test_data_and_clean_close():
    a, b = _connected()
    _queue(a, b"hello")
    _tell(a, b, 2.0)
    assert b.recv.take(None) == b"hello"
    a.send.closing = b.send.closing = True
    _tell(b, a, 2.1)
    assert a.send.bytes_acked == 5
    for src, dst, now in ((a, b, 3.0), (b, a, 3.1)):
        assert _segment(src, now) == b""
        assert _tell(src, dst, now).flags & F_FIN
    assert a.closed_cleanly and not a.finished(3.1)  # still owes the last ACK
    _tell(a, b, 3.2)
    assert b.closed_cleanly and b.finished(3.2)  # its FIN acknowledged a's
    assert not a.finished(3.3) and a.finished(10)  # b may have missed that ACK


def test_lingers_until_the_peers_next_retry():
    """The peer repeats its FIN at growing intervals while our ACKs get lost."""
    a, b = _connected(timeout=0.5)
    _queue(a, b"x")                                   # a measures short round trips,
    _tell(a, b, 1.3)
    _tell(b, a, 1.4)
    for p, now in ((a, 1.5), (b, 1.6)):               # b keeps its initial timeout
        p.send.closing = True
        _segment(p, now)
        _tell(p, b if p is a else a, now)
    assert a.closed_cleanly and not b.closed_cleanly
    now, wait = 1.6, 1.3 * b.timer.timeout()          # longest first interval
    for _ in range(3):
        a.build_frame(Due.NOW, now)                   # never arrives
        assert not a.finished(now + wait), wait
        now += wait
        _tell(b, a, now, Due.REPEAT)
        wait *= 2
    a.build_frame(Due.NOW, now)
    assert not a.finished(now + 3) and a.finished(now + 5.1)


def test_last_fin_is_repeated_while_the_peer_lingers():
    """The peer lingers for 1 s, whatever our own timeout and backoff."""
    def last_frame(payload):
        a, b = _connected(timeout=3.0)
        a.send.closing = b.send.closing = True
        _segment(a, 1.5)
        _tell(a, b, 1.5)
        _tell(b, a, 1.6)
        b.add_segment(0, payload, False)              # 0: as if no data was ever measured
        assert b.launch(1.65)
        _tell(b, a, 1.7)
        return a, b

    def lose_acks(a, b, now, wait, count):
        for _ in range(count):
            assert a.closed_cleanly and not b.closed_cleanly
            a.build_frame(Due.NOW, now)               # its ACK never arrives
            assert b.frame_due(now + 0.99 * wait, False) == Due.NOTHING
            now += 1.3 * wait                         # the longest, with jitter
            assert not a.finished(now)
            _tell(b, a, now, Due.REPEAT)
            wait *= 2                                 # may be a slow link, or no peer
        _tell(a, b, now)
        assert b.closed_cleanly

    for payload in (b"", b"last words"):
        a, b = last_frame(payload)
        lose_acks(a, b, 1.7, wait=0.3, count=4)
        a, b = last_frame(payload)
        b.timer.srtt = 2.0                            # one bad sample
        b.frame_written(b.build_frame(Due.NOW, 1.7), True, 1.7)
        lose_acks(a, b, 1.7, wait=0.7, count=3)

    a, _ = _connected(timeout=3.0)                    # b may still send: no hurry
    a.send.closing = True
    _put(a, bytes(100_000))
    f = a.build_frame(Due.NOW, 1.5)
    a.frame_written(f, True, 1.5)
    assert f.flags & F_FIN and a.frame_due(4.4, False) == Due.NOTHING

    # A big frame may just take long to arrive. So the FIN doesn't go along with it.
    a, b = last_frame(bytes(100_000))
    assert not a.recv.eof and b.frame_due(4.6, False) == Due.NOTHING
    _tell(a, b, 1.8)
    assert _segment(b, 1.8) == b""
    _tell(b, a, 1.8)
    lose_acks(a, b, 1.8, wait=0.3, count=4)


def test_third_leg_of_the_handshake_waits_for_the_first_data():
    a, b = _protocol(True, 1.0), _protocol(False, 1.0)
    _tell(a, b, 1.0)
    _tell(b, a, 1.1)
    assert 0 < a.reply_wait(1.1) < 0.011 and not a.reply_wait(1.12)
    _add(a, b"x", 1.105)
    assert not a.reply_wait(1.105)
    _segment(a, 1.105)
    assert _data(_tell(a, b, 1.105)) == b"x"
    assert b.state == State.ESTABLISHED and bytes(b.recv.unread) == b"x"
    assert b.reply_wait(1.105) > 0             # b's ACK may wait as usual
    _tell(b, a, 1.12)
    _queue(b, b"y", 1.0)
    _tell(b, a, 1.2)
    assert a.reply_wait(1.2) > 0                    # and so may a's


def test_ack_waits_only_for_an_app_that_answers_at_once():
    a, b = _connected()
    now = 2.0

    def request(*answers):
        """b's app adds one byte at each of ``answers``, in s after the request. -> did
        the ACK wait, and what did it carry"""
        nonlocal now
        now += 1.0
        _queue(a, b"?", now - 2)
        _tell(a, b, now)
        wait = b.reply_wait(now)
        f = None
        for t in [*answers, None]:
            if f is None and (t is None or t > wait):
                _segment(b, now + wait)
                f = _tell(b, a, now + wait)
                assert f.ack == a.send.next_seq
            if t is not None:
                _add(b, b"!", now + t)
        while b.send.flight or b.send.has_unsent:   # get the rest across
            now += 0.1
            if _segment(b, now):
                _tell(b, a, now)
            _tell(a, b, now + 0.01)
        return wait > 0, _data(f) if f.flags & F_DATA else b""

    assert request(0.001, 0.005) == (True, b"!!")    # in one frame, small as it is
    assert request() == (True, b"")
    assert request() == (False, b"")                 # it only listens: no more delay
    for _ in range(3):                               # answers every other frame
        assert request(0.005) == (False, b"")
        assert request() == (False, b"")
    assert request(0.005) == (False, b"")
    assert request(0.005) == (False, b"")
    assert request(0.005) == (True, b"!")            # seen to answer
    assert request(0.001, 0.05) == (True, b"!")
    assert request(0.001, 0.05) == (False, b"")      # in two parts: the ACK goes first
    assert request(0.001) == (False, b"")
    assert request(0.001) == (False, b"")
    assert request(0.001) == (True, b"!")

    _queue(a, b"?", now - 1)
    _tell(a, b, now + 1)
    assert b.reply_wait(now + 1) > 0
    _add(b, b"!", now + 1)
    assert not b.reply_wait(now + 1)                 # nothing to wait for


def test_ack_still_waits_if_more_comes_before_the_answer():
    d = AckDelay()
    for start in (1.0, 2.0, 3.0):                    # it answers all of a request in parts
        for t in (0.0, 0.001, 0.002):
            d.segment_accepted(start + t, last=False)
        assert 0 < d.left(start + 0.003) < 0.0071
        d.data_queued(start + 0.004)
    d.segment_accepted(4.0, last=False)
    d.segment_accepted(4.02, last=False)             # too late: it only listens
    assert not d.left(4.02)
    d.segment_accepted(4.021, last=True)
    assert d.left(4.021)

    d = AckDelay()
    d._replies = 0
    for i in range(3):                               # all in less than REPLY_WAIT
        d.segment_accepted(5.0 + i * 0.004, last=False)
        d.data_queued(5.001 + i * 0.004)
    assert d.left(5.008)


def test_ack_follows_soon_after_the_answer():
    d = AckDelay()
    d.connected(1.0)
    assert d.until == 1.0 + REPLY_WAIT
    d.data_queued(1.001)                             # the first request, with the handshake
    assert d.until == 1.001 + MORE

    def answer(start, *parts):
        """-> for how many ms the ACK waits, as seen after each part"""
        d.segment_accepted(start, last=False)
        assert d.until == start + REPLY_WAIT
        out = []
        for ms in parts:
            d.data_queued(start + ms / 1000)
            out.append(round(1000 * (d.until - start), 3))
        return out
    more = 1000 * MORE
    assert answer(2.0, 1) == [1 + more]
    assert answer(3.0, 1, 2.5) == [1 + more, 2.5 + more]
    assert answer(4.0, 0, 7) == [2.5, 7 + more]
    assert answer(5.0, 0, 6) == [7, 6 + more]        # it may take as long again,
    assert answer(6.0, 0) == [6]
    assert answer(7.0, 0) == [3]                     # but it seems that it doesn't
    assert answer(8.0, 9.5) == [1000 * REPLY_WAIT]   # never longer than without an answer
    d.segment_accepted(9.0, last=False)
    d.skip()
    assert not d.left(9.0) and d.took(9.5) == 0.5


def test_what_has_come_ends_the_wait_for_an_answer():
    a, b = _connected()
    _queue(a, b"?", 1.0)
    _tell(a, b, 2.0)
    assert abs(b.answer_wait(2.0) - REPLY_WAIT) < 1e-9
    _add(b, b"!", 2.0)
    assert 0 < b.answer_wait(2.0) < MORE + 1e-9 and not b.answer_wait(2.0 + 1.01 * MORE)
    b.send.closing = True                            # nothing can follow
    assert not b.answer_wait(2.0)


def test_ack_does_not_wait_for_long_if_a_round_trip_is_short():
    """It costs little to send the answer on its own, as through a file."""
    assert worthwhile(0.01, None) == worthwhile(0.01, 0.04) == worthwhile(0.01, 9.0) == 0.01
    assert worthwhile(0.01, 0.02) == 0.005 and worthwhile(0.0, 0.02) == 0.0
    for late in (False, True):
        a, b = _connected()
        b.send.late = late
        b.timer.srtt = 0.008
        _queue(a, b"?", 1.0)
        _tell(a, b, 2.0)
        assert b.reply_wait(2.0) == 0.002 and 0 < b.reply_wait(2.009) < 0.0011


def test_source_that_knows_better_decides_how_long_an_ack_waits():
    a, b = _connected()
    b.send.late = True
    assert not b.reply_wait(2.0)                     # nothing to answer yet
    for i in range(4):                               # even if it has never answered
        _queue(a, b"x", 1.0 + i)
        _tell(a, b, 2.0 + i)
        assert 0 < b.reply_wait(2.0 + i) < 0.011 and not b.reply_wait(2.02 + i)
        _add(b, b"small", 2.0 + i)                   # room for an answer all the same
        assert b.reply_wait(2.0 + i) > 0
        _segment(b, 2.0 + i)
        assert not b.reply_wait(2.0 + i)             # no room for more now
        _tell(b, a, 2.1 + i)
        _tell(a, b, 2.2 + i)


def test_ack_of_the_last_segment_waits_for_our_own_end():
    a, b = _connected()
    for i in range(3):                    # b's app only listens
        _queue(a, b"x", 1.0 + i)
        _tell(a, b, 2.0 + i)
        _tell(b, a, 2.1 + i)
    assert not b.reply_wait(4.0)
    a.send.closing = True
    _add(a, b"y", 5.0)
    _segment(a, 5.0)
    assert _tell(a, b, 5.0).flags & F_FIN
    assert 0 < b.reply_wait(5.0) < 0.011 and not b.reply_wait(5.02)
    b.send.closing = True
    assert not b.reply_wait(5.005)
    _segment(b, 5.005)
    f = _tell(b, a, 5.005)
    assert f.flags & F_FIN and f.ack == a.send.next_seq
    assert a.state == State.CLOSED


class RdpEnd:
    """One end of a modelled RDP session, in virtual time. A text gets here as soon as it
    is written, plus ``delay``, but is only fetched when read, which takes 80 ms. If it is
    replaced meanwhile, a read by an end that ``hangs`` is given up after 5 s. So is one by
    either end if their texts have crossed: each then has to ask the other for it."""

    def __init__(self, active, hangs=False, delay=0.04):
        self.p, self.hangs, self.delay = _protocol(active, 1.0), hangs, delay
        self.coming, self.text, self.fetching = [], None, None
        self.now, self.busy, self.hung, self.hanging = 1.0, 0.0, 0, False
        self.theirs = False                      # the text here is the other end's

    def step(self, now, peer, lost=lambda: False):
        self.now = now
        while self.coming and self.coming[0][0] <= now:
            self.text, self.theirs = self.coming.pop(0)[1], True
        if now < self.busy:
            return
        p = self.p
        if self.hanging:
            self.hanging = False
            p.read_hung(now)
        elif self.fetching is None and self.text is not None and not p.gives_way(now):
            self.fetching, self.busy = self.text, now + 0.08
            return
        if self.fetching is not None:
            if (self.fetching is not self.text or self.theirs and peer.theirs) and self.hangs:
                self.fetching, self.busy, self.hanging = None, now + 5.0, True
                self.hung += 1
                return
            f, self.text, self.fetching = self.text, None, None
            _hear(p, f, now)
            if p.reply_wait(now):
                self.busy = now + p.reply_wait(now)
                return
        _segment(p, now)
        due = p.frame_due(now, False)
        if due != Due.NOTHING:
            f = p.build_frame(due, now)
            p.frame_written(f, True, now)
            self.text, self.theirs = None, False
            if not lost():
                peer.coming.append((now + self.delay, f))


def _requests(a, b, n, after, lost=lambda: False):
    """a sends a byte ``n`` times, and b's app answers ``after`` s after it got it. -> how
    long each one took"""
    now, took, asked, answer_at = a.now, [], None, None
    while len(took) < n:
        now += 0.002
        assert now < 2000, took
        if asked is None and a.p.state == State.ESTABLISHED:
            asked = now
            _add(a.p, b"?", now)
        if b.p.recv.take(None):
            answer_at = now + after
        if answer_at is not None and now >= answer_at:
            answer_at = None
            _add(b.p, b"!", now)
        a.step(now, b, lost)
        b.step(now, a, lost)
        if a.p.recv.take(None):
            took.append(now - asked)
            asked = None
    return took


def test_quick_second_frame_that_hangs_the_reader():
    for before, after in itertools.product((2, 50), (0.02, 0.035, 0.05)):
        a, b = RdpEnd(True), RdpEnd(False)
        _requests(a, b, before, after)        # however often it went well
        a.hangs = True
        _requests(a, b, 30, after)            # By chance, it may take more than one to find a
        hung = a.hung                         # pause that is enough,
        assert hung, (before, after)
        took = _requests(a, b, 30, after)     # but then none hangs
        assert a.hung == hung and max(took) < 0.6, (before, after, took)
        assert max(a.p._spacing.pause, b.p._spacing.pause) < 0.3  # not as long as that took
    a, b = RdpEnd(True, hangs=True), RdpEnd(False)
    _requests(a, b, 30, 0.0)
    assert a.hung == 0                        # the ACK and the answer share a frame


def test_peer_that_starts_late_and_hangs_at_once_does_not_slow_us_down():
    a, b = _connected()
    a.timer.srtt = b.timer.srtt = None                # not even the handshake was measured
    a.read_hung(5.0)
    b.on_frame(Frame(flags=F_ACK | F_HUNG, session=b.session, tx=a._tx + 1, echo=b._tx), None, 5.0)
    assert a._spacing.pause == b._spacing.pause == 0.01

    a, b = _connected()
    a.timer.srtt = b.timer.srtt = 6.0                 # the SYN waited for so long
    for n in range(1, 4):                             # one that only receives has to learn, too
        a.read_hung(10.0 * n)
        a._owe_now = True
        _tell(a, b, 10.0 * n + 1)
        assert a._spacing.pause == b._spacing.pause == 0.01 * 2 ** n
        b._owe_now = True
        _tell(b, a, 10.0 * n + 2)
        a._owe_now = True
        _tell(a, b, 10.0 * n + 3)
    a.timer.srtt = 0.09
    a.read_hung(50.0)
    assert a._spacing.pause == 0.09


def test_what_waits_between_frames():
    a, b = _connected()
    b._spacing.pause, now = 0.1, 10.0

    def ack_a_request():
        nonlocal now
        now += 10.0
        _queue(a, b"?", now - 1)
        _tell(a, b, now)
        b.timer.srtt = 0.1
        _tell(b, a, now + 0.02)

    # More data can come until then.
    ack_a_request()
    _add(b, b"1", now + 0.03)
    assert _segment(b, now + 0.09) is None
    _add(b, b"2", now + 0.1)
    assert _segment(b, now + 0.13) == b"12"
    _tell(b, a, now + 0.13)
    _tell(a, b, now + 0.14)

    # Other news waits too, but not after a frame that the peer has
    ack_a_request()
    b._owe_now = True
    assert b.frame_due(now + 0.09, False) == Due.NOTHING
    assert b.frame_due(now + 0.13, False) == Due.NOW
    _queue(a, b"?", now - 1)
    _tell(a, b, now + 0.05)
    _tell(b, a, now + 0.06)

    # written after it had read ours, or if somebody has replaced our frame.
    ack_a_request()
    _queue(a, b"?", now - 1)
    f = a.build_frame(Due.NOW, now + 0.05)
    f.echo -= 1                                     # it crossed ours
    _hear(b, f, now + 0.05)
    assert b.frame_due(now + 0.06, False) == Due.NOTHING
    _add(b, b"3", now + 0.13)
    _segment(b, now + 0.13)
    f = b.build_frame(Due.NOW, now + 0.13)
    b.frame_written(f, True, now + 0.13)
    assert b.frame_due(now + 0.14, True) == Due.NOW

    # Preparing the next segment never waits.
    _add(b, bytes(1000), now + 0.14)
    assert _segment(b, now + 0.14, ahead=True) == bytes(1000)


def test_both_ends_hang_as_their_frames_have_crossed():
    # Each then waits for the other's text, and gives up at the same time.
    for ms in range(0, 60, 5):
        a, b = RdpEnd(True, hangs=True), RdpEnd(False, hangs=True)
        _requests(a, b, 5, 0.1)
        now = a.now + 1
        _add(a.p, b"1", now)
        _add(b.p, b"2", now + ms / 1000)
        end = now + 14
        got = set()
        while len(got) < 2:
            now += 0.002
            assert now < end, (ms, got)          # not again and again
            a.step(now, b)
            b.step(now, a)
            got |= {p for p in (a, b) if p.p.recv.take(None)}


def test_passive_side_lets_the_other_go_first_after_a_hung_read():
    def news(srtt=0.1):
        a, b = _connected()
        for p in (a, b):
            _measured(p, srtt)
            _queue(p, b"x", 9.0)
            p.read_hung(10.0)
        return a, b

    a, b = news()
    assert a.frame_due(10.0, False) == Due.NOW
    assert b.frame_due(10.29, True) == Due.NOTHING and b.frame_due(10.3, False) == Due.NOW
    b.read_hung(15.3)                                 # nothing came, so only a write may help
    assert b.frame_due(15.3, False) == Due.NOW
    b.read_hung(20.3)
    assert b.frame_due(20.59, False) == Due.NOTHING

    a, b = news()
    _tell(a, b, 10.1)
    assert b.frame_due(10.1, False) == Due.NOW        # it has come
    b.read_hung(15.0)
    assert b.frame_due(15.29, False) == Due.NOTHING   # another one

    a, b = news(srtt=3.0)                             # the active one doesn't wait until it
    a.frame_written(a.build_frame(Due.NOW, 10.0), True, 10.0)        # would repeat its frame,
    assert a.frame_due(10.1, False) == Due.NOTHING
    a.timer.back_off()
    a.frame_written(a.build_frame(Due.NOW, 10.0), True, 10.0)
    assert a.frame_due(15.0, False) == Due.NOTHING
    a.read_hung(15.0)
    assert a.frame_due(15.0, False) == Due.NOW and not a.gives_way(15.0)
    a, _ = _connected()
    a.read_hung(10.0)
    assert a.frame_due(10.0, False) == Due.NOTHING    # unless it has none
    a._owe_now = True
    a.read_hung(10.0)
    assert a.frame_due(10.0, False) == Due.NOW

    _, b = news(srtt=0.8)
    assert b.frame_due(10.79, False) == Due.NOTHING and b.frame_due(10.8, False) == Due.NOW


def test_both_leave_more_time_between_frames_after_a_hung_read():
    def pauses():
        return [round(p._spacing.pause, 3) for p in (a, b)]

    a, b = _connected()
    _measured(a, 0.1); _measured(b, 0.2)
    assert pauses() == [0.01, 0.01]                   # as often as they look
    a.read_hung(2.0)
    a.read_hung(2.0)                                  # the same text again
    assert pauses() == [0.06, 0.01]
    for now in (3.0, 4.0):                            # until one has arrived
        a._owe_now = True
        assert a.build_frame(Due.NOW, now).flags & F_HUNG
    b._echo = a._tx - 2
    b._owe_now = True
    _tell(b, a, 4.5)                                  # this is from before
    for now in (5.0, 6.0):
        a._owe_now = True
        assert _tell(a, b, now).flags & F_HUNG
        assert pauses() == [0.06, 0.11]
    b._owe_now = True
    assert not _tell(b, a, 7.0).flags & F_HUNG
    a._owe_now = True
    assert not _tell(a, b, 8.0).flags & F_HUNG
    assert pauses() == [0.06, 0.11]

    for now in (10.0, 20.0):                          # it wasn't enough, but there is a limit
        a.timer.srtt, b.timer.srtt = 0.1, 0.2
        a.read_hung(now)
        a._owe_now = True
        assert _tell(a, b, now + 2).flags & F_HUNG
        b._owe_now = True
        _tell(b, a, now + 3)
        a._owe_now = True
        _tell(a, b, now + 4)
    assert pauses() == [0.1, 0.2]

    a.read_hung(25.0)                                 # the first one is enough
    for now in (26.0, 26.1):
        a._owe_now = True
        a.build_frame(Due.NOW, now)
    f = Frame(flags=F_ACK, session=a.session, tx=99, echo=a._tx - 1)
    a.on_frame(f, None, 26.2)
    assert not a._spacing.telling

    a.timer.srtt = 0.05
    a.read_hung(30.0)
    assert pauses() == [0.1, 0.2]                     # never less


def test_time_that_a_read_hung_is_no_round_trip():
    """Or both would leave far too much time between their frames, and repeat them late."""
    def usual():
        return [round(p.timer.srtt, 3) for p in (a, b)]

    a, b = _connected()
    now = 2.0
    for _ in range(30):
        _queue(a, b"?", now - 1)
        _tell(a, b, now)
        _queue(b, b"!", now - 1)
        _tell(b, a, now + 0.1)
        now += 0.2
    _tell(a, b, now)
    now += 1
    before = usual()
    _queue(a, b"?", now - 1)
    _tell(a, b, now)
    _queue(b, b"!", now - 1)
    f = b.build_frame(Due.NOW, now + 0.1)
    b.frame_written(f, True, now + 0.1)
    a.read_hung(now + 5)
    _hear(a, f, now + 5.1)
    assert _tell(a, b, now + 5.2).flags & F_HUNG
    assert usual() == before
    _queue(b, b"y", now + 5)                          # the next ones count again
    _tell(b, a, now + 6)
    a._owe_now = True
    _tell(a, b, now + 6.5)
    assert b.timer.srtt > before[1]


def test_unanswered_frame_is_repeated_with_backoff():
    a, b = _connected()
    _queue(a, b"x")
    first = a.build_frame(Due.NOW, 2.0)
    a.frame_written(first, True, 2.0)
    assert a.frame_due(2.05, False) == Due.NOTHING
    assert a.frame_due(3.31, False) == Due.REPEAT     # 1 s timeout, 30% jitter
    again = a.build_frame(Due.REPEAT, 3.31)
    a.frame_written(again, True, 3.31)
    assert (again.seq, again.payload) == (first.seq, first.payload)
    assert again.tx > first.tx
    assert a.frame_due(5.30, False) == Due.NOTHING    # now 2 s
    assert a.frame_due(5.92, False) == Due.REPEAT


def test_handshake_says_little_about_the_round_trip():
    """With a password, it includes the time that the peer needs to make the key."""
    timer = RetransmitTimer(0.5, 8.0, 0.01)
    timer.frame_sent(1, 1.0)
    timer.frame_answered(1, 2.0)
    assert timer.srtt == 1.0
    timer.data_acked = True
    for tx, took, srtt in ((2, 0.25, 0.25), (3, 0.5, 0.25 + 0.25 / 8)):  # averaged from then on
        timer.frame_sent(tx, 10.0 * tx)
        timer.frame_answered(tx, 10.0 * tx + took)
        assert timer.srtt == srtt


def test_timer_remembers_only_the_last_frames():
    """A connection may last for weeks."""
    t = RetransmitTimer(1.0, 8.0, 0.01)
    for tx in range(1000):
        t.frame_sent(tx, float(tx))
    assert len(t._sent_at) <= 64
    t.frame_answered(999, 999.5)
    assert t.srtt == 0.5


def test_replaced_frame_is_rewritten_but_not_all_the_time():
    a, b = _connected(timeout=60.0)

    def writes(start, end, clobbered):
        """When does a write, looking every 10 ms?"""
        out = []
        for i in range(round(start * 100), round(end * 100)):
            if a.frame_due(i / 100, clobbered) == Due.NOW:
                f = a.build_frame(Due.NOW, i / 100)
                a.frame_written(f, True, i / 100)
                _hear(b, f, i / 100)
                out.append(round(i / 100, 2))
        return out

    for now, data in ((2.0, b"x"), (12.0, b"y")):
        _queue(a, data, now)
        assert writes(now, now + 1, False) == [now]   # news don't wait
        t = writes(now + 1, now + 5, True)            # replaced each time
        assert t[7] == round(now + 1.07, 2)                     # a few times at once
        gaps = [round(y - x, 2) for x, y in zip(t[7:], t[8:], strict=False)]
        for gap, want in zip(gaps, [0.01, 0.02, 0.04, 0.08, 0.16, 0.32, 0.5, 0.5], strict=False):
            assert want <= gap <= want + 0.011, gaps  # up to one look later
        # The last one isn't forgotten.
        assert len(writes(now + 5, now + 6, False)) == 1
        assert writes(now + 6, now + 6.01, True) == [now + 6]
        assert writes(now + 6.01, now + 6.1, True) == []
        _tell(b, a, now + 6.1)                        # the answer came all the same
        assert writes(now + 6.1, now + 8, True) == []


def test_frame_that_is_always_replaced_may_be_too_large():
    """Then the peer doesn't see it either, but the timer starts over with each write."""
    a, _ = _many(FrameSize(300, 300, 100))
    now, last, seen = 2.0, "abc", []
    while last == "abc" and now < 20:
        if (due := a.frame_due(now, clobbered=now > 2)) != Due.NOTHING:
            last = _letters(f := a.build_frame(due, now))
            a.frame_written(f, True, now + 0.1)
            seen.append(due)
        now += 0.1
    assert last == "a" and set(seen) == {Due.NOW}
    assert 5 < now < 6                                # after 1 s, and then another 2


def test_time_in_which_a_frame_could_not_be_written_does_not_count():
    a, _ = _many(FrameSize(300, 300, 100))
    f = a.build_frame(Due.NOW, 2.0)
    a.frame_written(f, False, 2.0)
    for now in (10.0, 20.0, 30.0):                    # still busy
        a.frame_written(f := a.build_frame(Due.NOW, now), now == 30.0, now)
        assert _letters(f) == "abc"
    assert _letters(_lose(a, 30.9)) == "abc" and a.send.flight.unanswered == 0
    assert _letters(_lose(a, 31.1)) == "abc" and a.send.flight.unanswered == 1
    assert _letters(_lose(a, 33.0)) == "abc" and _letters(_lose(a, 33.2)) == "a"


def test_peer_that_looks_less_often_is_no_reason_for_smaller_frames():
    """After a quiet time it may notice our first frame late. That may be up to 2 s."""
    for quiet, late in ((1.9, 0.0), (4.0, 0.2), (20.0, 1.0), (40.0, 2.0), (1000.0, 2.0)):
        for asked_first in (False, True):             # the engine may do either
            a, _ = _connected(a_opts=dict(size=FrameSize(300, 300, 100)))
            a.send.source.capacity = 1000
            assert a.quiet(2.0) < 1
            now = a._busy_at + quiet
            _add(a, bytes(300), now)
            if asked_first:
                a.quiet(now)
            _cut(a, now)
            _lose(a, now)
            a.quiet(now)
            for after, size in ((0.99, 300), (1.01, 300), (2.99, 300), (3.02, 100)):
                assert len(_data(_lose(a, now + late + after))) == size, (quiet, after)


def test_new_request_starts_rewriting_over():
    """However often our answers to an old one, which nobody read, were replaced."""
    b = _protocol(False, 60.0)
    for start in (1.0, 5.0):
        _tell(_protocol(True, 60.0), b, start)
        for i in range(8):
            now = start + i / 100
            assert b.frame_due(now, True) == Due.NOW, now
            b.frame_written(b.build_frame(Due.NOW, now), True, now)
        for i in range(20):
            now = start + 1 + i / 100
            if b.frame_due(now, True) == Due.NOW:
                b.frame_written(b.build_frame(Due.NOW, now), True, now)
        assert b.frame_due(now, True) == Due.NOTHING


def test_failed_write_is_retried_at_once():
    a, _ = _connected()
    _queue(a, b"x")
    a.frame_written(a.build_frame(Due.NOW, 2.0), False, 2.0)
    assert a.frame_due(2.0, False) == Due.NOW


def test_old_and_duplicate_frames():
    a, b = _connected()
    _queue(a, b"x")
    f = _tell(a, b, 2.0)
    _tell(b, a, 2.1)
    _hear(b, f, 2.2)                                  # resurfaces: tx is old
    assert bytes(b.recv.unread) == b"x" and b.frame_due(2.2, False) == Due.NOTHING
    f.tx += 100                                       # repeated by the peer
    _hear(b, f, 9.0)
    assert bytes(b.recv.unread) == b"x" and b.frame_due(9.0, False) == Due.NOW


def test_segment_after_a_missing_one_is_not_taken():
    """Our peer never sends one before the last has arrived. If it did, we would lose that."""
    _, b = _connected()
    session, tx = b.session, b._peer_tx

    def comes(seq, data, flags=F_ACK | F_DATA):
        nonlocal tx
        tx += 1
        f = Frame(flags, session=session, seq=seq, tx=tx,
                  payload=pack_segments([(False, data)]))
        _hear(b, f, 2.0)

    comes(1, b"two")
    comes(1, b"two", F_ACK | F_DATA | F_FIN)
    assert (b.recv.next_seq, b.recv.eof, b.recv.unread) == (0, False, b"")
    comes(0, b"one ")
    comes(1, b"two", F_ACK | F_DATA | F_FIN)
    assert (b.recv.next_seq, b.recv.eof, b.recv.unread) == (2, True, b"one two")


def test_compressed_segment_that_is_cut_off_is_invalid():
    packed = zlib.compress(b"data" * 100)
    assert unpack(pack_segments([(True, packed)])) == [b"data" * 100]
    for n in range(len(packed)):
        assert unpack(pack_segments([(False, b"x"), (True, packed[:n])])) is None, n


def test_full_receiver_pauses_the_sender():
    a, b = _connected()
    _queue(a, bytes(60))
    _tell(a, b, 2.0)
    assert _tell(b, a, 2.1).flags & F_HOLD
    _queue(a, b"more")
    assert a.send.flight is None and a.frame_due(2.2, False) == Due.NOTHING
    b.recv.take(20)
    assert not b.data_read()                         # still more than half full
    b.recv.take(None)
    assert b.data_read()
    _tell(b, a, 2.3)
    assert _segment(a, 2.4) is None and a.send.flight is not None


def test_sender_that_ignores_our_pause_gets_no_ack():
    a, b = _connected()
    _queue(a, bytes(60))
    _tell(a, b, 2.0)
    first = _tell(b, a, 2.1)
    a.send.peer_hold = False                          # it doesn't care
    _queue(a, b"more")
    for now in (2.2, 2.4):
        f = a.build_frame(Due.NOW, now)
        a.frame_written(f, True, now)
        _hear(b, f, now)
        answer = _tell(b, a, now + 0.1)               # not left without an answer
        assert answer.flags & F_HOLD and answer.ack == first.ack
        assert len(b.recv.unread) == 60
    b.recv.take(None)                                 # and nothing is lost
    assert b.data_read()
    f = a.build_frame(Due.NOW, 3.0)
    _hear(b, f, 3.0)
    assert b.recv.take(None) == b"more"


def test_segment_that_crosses_our_pause_is_taken():
    """The peer can't know yet that we are full."""
    a, b = _connected()
    _queue(a, bytes(40))
    _tell(a, b, 2.0)
    _tell(b, a, 2.1)
    _queue(a, bytes(40))
    b.recv.put_back(bytearray(20))                    # full, and nobody was told
    _tell(a, b, 2.2)
    assert len(b.recv.unread) == 100


def test_large_frame_that_never_arrives_is_explained():
    """Some links drop large texts, while small ones still pass."""
    def lose(payload, seconds, acked=0, seen=False, reset=b"no response"):
        a, b = _connected()
        if acked:
            _put(a, bytes(acked))
            _tell(a, b, 1.5)
            b.recv.take(None)
            _tell(b, a, 1.6)
        _put(a, bytes(payload))
        f = a.build_frame(Due.NOW, 3.0)
        a.frame_written(f, True, 3.0)
        if reset is None:
            a.check_alive(3.0 + seconds)
        else:
            a.on_frame(Frame(flags=F_RST | F_ACK, session=b.session, tx=99, payload=reset,
                             echo=f.tx if seen else f.tx - 1), None, 3.0 + seconds)
        return a.error

    for reset in (None, b"no response"):
        assert "mtu" in lose(100_000, 61, reset=reset)
        assert "mtu" not in lose(100, 61, reset=reset)     # as small as an ACK
        assert "mtu" not in lose(100_000, 61, acked=100_000, reset=reset)  # one did arrive
    assert "mtu" not in lose(100_000, 61, seen=True)
    assert "mtu" not in lose(100_000, 2)                   # it may still be on its way


def _many(size, closing=False):
    """-> a connected pair of which the first has segments of 100 bytes: a to e"""
    a, b = _connected(a_opts=dict(size=size))
    a.send.source.capacity = b.recv._limit = 1 << 20
    for c in b"abcde":
        _add(a, bytes([c]) * 100, 2.0)
    a.send.closing = closing
    _cut(a, 2.0)
    return a, b


def _cut(p, now, ahead=False):
    """Make all segments that are due, of 100 bytes."""
    while p.segment_due(ahead, now):
        raw = p.send.source.take(100)
        p.add_segment(len(raw), raw, False)
    p.launch(now)


def _letters(f):
    return _data(f)[::100].decode()


def _lose(a, now):
    """a writes a frame that gets lost, or the same again. -> it"""
    f = a.build_frame(Due.REPEAT if a.send.flight.first_tx else Due.NOW, now)
    a.frame_written(f, True, now)
    return f


def test_app_that_adds_a_little_all_the_time():
    """Its frame does get sent, without waiting for it to be full."""
    a, b = _connected(a_opts=dict(size=FrameSize(300, 300, 100)))
    now, made = 2.0, 0
    _add(a, b"x", now)
    assert not a.segment_due(False, now)              # there may be more in a moment
    now += 0.02
    while a.segment_due(False, now):
        a.add_segment(1, a.send.source.take(1), False)
        _add(a, b"x", now)
        made += 1
        assert made < 100
    a.launch(now)
    f = _tell(a, b, now)
    assert len(_data(f)) == made == 6                 # twice as many as if they were full


def test_frame_carries_several_segments():
    a, b = _many(FrameSize(300, 300, 100), closing=True)
    f = _tell(a, b, 2.0)
    assert (_letters(f), f.seq, f.flags & F_FIN) == ("abc", 0, 0)
    _cut(a, 2.0, ahead=True)                          # all there is, with the end
    assert _tell(b, a, 2.1).ack == 3 and a.send.bytes_acked == 300
    _cut(a, 2.1)
    f = _tell(a, b, 2.2)
    assert (_letters(f), f.seq, bool(f.flags & F_FIN)) == ("de", 3, True)
    assert b.recv.eof and len(b.recv.take(None)) == 500


def test_frame_is_full_if_it_holds_much_data():
    """... however well that compresses: the peer has to keep it."""
    a, _ = _connected(a_opts=dict(size=FrameSize(600, 600, 100)))
    a.send.source.capacity = 1 << 20
    _add(a, bytes(20_000), 2.0)
    while a.segment_due(False, 2.0):
        a.send.source.take(1000)
        a.add_segment(1000, b"z" * 10, True)
    a.launch(2.0)
    assert (a.send.flight.count, a.send.flight.payload) == (a.send.next_seq, 40) == (4, 40)


def test_only_as_many_segments_are_made_as_fit_in_a_frame():
    """What waits for longer may still grow, or be taken back."""
    a, _ = _many(FrameSize(300, 300, 100))
    assert (a.send.next_seq, a.send.source.waiting) == (3, 200)


def test_lost_connection_is_only_blamed_on_a_large_frame_if_there_was_time():
    for at, blamed in ((10.0, True), (60.5, False)):
        a, _ = _connected(a_opts=dict(size=FrameSize(20_000, 20_000, 10_000)))
        _put(a, bytes(9000), at)
        _lose(a, at)
        assert not a.check_alive(62.0)
        assert ("8 KiB of data, more than any before, never arrived" in str(a.error)) == blamed


def test_segments_left_over_fill_a_frame():
    """After a smaller frame, there may be more ready than fits in the next."""
    for raw, payload, fit in ((10, 99, 2), (10, 1, 4), (1500, 1, 3)):
        a, _ = _connected(a_opts=dict(size=FrameSize(200, 200, 100)))
        for _ in range(6):
            a.add_segment(raw, b"z" * payload, True)
        a.launch(2.0)
        assert (a.send.flight.count, a.send.flight.payload) == (fit, fit * payload), payload


def test_only_frames_written_once_tell_how_long_they_take():
    for written, size in ((1, 200), (2, 100)):
        a, b = _many(FrameSize(100, 200, 100))
        a.send.size.try_after, now = 0, 2.0
        for _ in range(2):
            for _ in range(written):
                f = _lose(a, now)
                now += 0.1
            _hear(b, f, now)
            _tell(b, a, now)
            now += 0.1
            _cut(a, now)
        assert a.send.size.now == size, written


def test_time_that_a_read_hung_says_nothing_about_the_size():
    for hung in (None, "a", "b"):
        a, b = _many(FrameSize(100, 100, 100))
        told = []
        a.send.size.arrived = lambda payload, took: told.append(took)
        a.read_hung(1.9)                              # not if that was before the frame
        _hear(b, _lose(a, 2.0), 2.0)
        if hung == "a":
            a.read_hung(7.0)
        elif hung == "b":
            b.read_hung(7.0)
        b._owe_now = True
        _tell(b, a, 7.5)
        assert told == [None if hung else 5.5], hung


def test_ack_of_data_is_a_round_trip():
    a, b = _connected()
    _queue(a, b"x", now=2.0)
    _tell(a, b, 3.0)
    _tell(b, a, 3.25)
    assert a.timer.srtt == 0.25


def test_frame_is_repeated_with_fewer_segments():
    """... once it seems too large. Then the peer may have got the large one or not."""
    for arrived in (False, True):
        a, b = _many(FrameSize(300, 300, 100))
        large = _lose(a, 2.0)
        assert _letters(large) == _letters(_lose(a, 4.0)) == "abc"   # lost once: no reason
        if arrived:
            _hear(b, large, 4.1)                      # but its ACK gets lost
        small = _lose(a, 9.0)
        assert (_letters(small), small.seq) == ("a", 0)
        _hear(b, small, 9.1)
        assert _tell(b, a, 9.2).ack == (3 if arrived else 1)
        assert a.send.bytes_acked == (300 if arrived else 100)
        _cut(a, 9.3)
        # Nothing twice, and nothing left out
        now, got = 9.3, _letters(large if arrived else small)
        while a.send.flight:
            got += _letters(_tell(a, b, now))
            _tell(b, a, now + 0.1)
            now += 0.2
            _cut(a, now)
        assert got == "abcde" and b.recv.take(None)[::100] == b"abcde"


def test_late_ack_of_a_larger_frame():
    """It may also come when the next, smaller one is already on its way."""
    a, b = _many(FrameSize(300, 300, 100))
    large = _lose(a, 2.0)
    _lose(a, 4.0)
    small = _lose(a, 9.0)
    _hear(b, small, 9.1)
    _tell(b, a, 9.2)
    a.send.size.now = 100
    a.launch(9.3)
    assert _letters(_lose(a, 9.3)) == "b"
    large.tx = a._tx                                  # as if it came only now
    _hear(b, large, 9.4)
    assert b.recv.next_seq == 3
    _tell(b, a, 9.5)
    assert a.send.bytes_acked == 300 and a.send.flight is None
    _cut(a, 9.6)
    assert _letters(_tell(a, b, 9.6))[0] == "d"


def test_late_ack_before_the_next_frame():
    a, _ = _many(FrameSize(300, 300, 100))
    for now in (2.0, 4.0, 9.0):
        _lose(a, now)
    assert a.send.acknowledge(1, 9.1) and a.send.flight is None
    assert a.send.acknowledge(3, 9.2) and a.send.bytes_acked == 300


def test_segments_can_only_get_so_large_when_unpacked():
    """Together, and before they take the memory."""
    half = zlib.compress(bytes(MAX_INFLATE // 2))
    assert [len(d) for d in unpack(pack_segments([(True, half)] * 2))] == [MAX_INFLATE // 2] * 2
    assert unpack(pack_segments([(True, half)] * 2 + [(True, zlib.compress(b"x"))])) is None
    with mock.patch.object(segment, "MAX_INFLATE", 1000):
        packed = True, zlib.compress(bytes(400))
        assert unpack(pack_segments([(False, bytes(600)), packed])) == [bytes(600), bytes(400)]
        for raw in (601, 1001, 1002):                 # those that aren't compressed count too
            assert unpack(pack_segments([(False, bytes(raw)), packed])) is None
            assert unpack(pack_segments([packed, (False, bytes(raw))])) is None
    bomb = pack_segments([(True, zlib.compress(bytes(3 * MAX_INFLATE)))])
    tracemalloc.start()
    try:
        assert unpack(bomb) is None
        assert tracemalloc.get_traced_memory()[1] < 2.5 * MAX_INFLATE
    finally:
        tracemalloc.stop()


def test_largest_frame_can_be_unpacked():
    send = SendBuffer(SEGMENT, MAX_RAW, SendQueue(threading.RLock(), 1), max_delay=0,
                      size=FrameSize(MAX_MTU, MAX_MTU, SEGMENT))
    for _ in range(100):
        send.add_segment(MAX_RAW - 1, b"z", True)
    send.launch(False)
    assert MAX_MTU < sum(s.raw_len for s in send.in_flight()) <= MAX_INFLATE


def test_ack_of_what_was_never_sent_is_ignored():
    a, _ = _many(FrameSize(200, 200, 100))
    _lose(a, 2.0)
    for ack in (0, 3, 4, 1 << 31):
        assert not a.send.acknowledge(ack, 2.1)
    assert a.send.acknowledge(1, 2.1) and not a.send.acknowledge(1, 2.1)  # only a part: fine
    _cut(a, 2.2)
    assert _letters(_lose(a, 2.2)) == "bc"


def test_end_of_the_stream_gets_no_large_company():
    """If the peer has ended its own, it only waits for a moment: see `add_segment`."""
    for theirs in (False, True):
        a, _ = _connected(a_opts=dict(size=FrameSize(20_000, 20_000, 10_000)))
        a.recv.eof = theirs
        a.add_segment(9000, bytes(9000), False)
        a.send.closing = True
        a.add_segment(0, b"", False)
        a.launch(2.0)
        assert bool(_lose(a, 2.0).flags & F_FIN) == (not theirs)


def test_full_side_takes_the_end_but_no_data():
    for data, taken in (([b""], True), ([b"x", b""], False)):
        _, b = _connected()
        b.recv.put_back(bytearray(60))
        b.recv.told_hold = True
        b.on_frame(Frame(F_ACK | F_DATA | F_FIN, session=b.session, tx=99, payload=pack_segments(
            [(False, d) for d in data])), data, 2.0)
        assert b.recv.eof == taken and b.frame_due(2.0, False) == Due.NOW


def test_full_peer_is_no_reason_for_smaller_frames():
    """It answers, so our frames do arrive."""
    a, b = _many(FrameSize(300, 300, 100))
    b.recv.told_hold, b.recv._limit = True, 0
    now = 2.0
    for due in (Due.NOW, Due.REPEAT, Due.REPEAT, Due.REPEAT):
        assert _letters(_tell(a, b, now, due)) == "abc"
        assert _tell(b, a, now + 0.1).ack == 0
        now += 9


def _steady(size, n, seconds, payload=None):
    """``n`` full frames arrive, which takes each so many seconds: a number, or what gives it
    for a size"""
    for _ in range(n):
        size.arrived(payload or size.now, seconds(size.now) if callable(seconds) else seconds)


KIB = 1024


def _size(start=256, largest=4096):
    return FrameSize(start * KIB, largest * KIB, 64 * KIB)


def test_frames_stay_small_while_something_small_waits():
    size = _size()
    size.hurry()                                      # no reason to change it
    assert size.now == 256 * KIB and not size.why
    for _ in range(40):
        _steady(size, 1, 1.0)
        size.hurry()
    assert size.now == 256 * KIB
    _steady(size, 40, 1.0)                            # nothing small any more
    assert size.now > 1024 * KIB
    size.hurry()
    assert size.now == 256 * KIB and "small" in size.why
    _steady(size, 8, 1.0)                             # not at once, but it's still possible
    assert size.now == 256 * KIB
    _steady(size, 40, 1.0)
    assert size.now > 1024 * KIB

    size = _size()                                    # not to a size that doesn't arrive
    size.unanswered(256 * KIB, 2)
    assert size.now < 256 * KIB
    now = size.now
    size.hurry()
    assert size.now == now


def test_answer_that_takes_no_time_to_measure():
    """Windows' clock only ticks every 15 ms."""
    size = _size()
    size.try_after = 0
    _steady(size, 2, 0.0)
    assert size.now == 512 * KIB


def test_size_grows_in_a_long_transfer():
    size = _size()
    _steady(size, 9, 1.0)
    assert size.now == 256 * KIB                      # if that fails, it takes seconds
    _steady(size, 1, 1.0)
    assert size.now == 512 * KIB
    _steady(size, 9, 1.0)
    assert size.now == 512 * KIB                      # twice as fast, but that may fail too
    _steady(size, 1, 1.0)
    assert size.now == 1024 * KIB
    _steady(size, 40, 1.0)
    assert size.now == 4096 * KIB


def test_size_that_is_no_faster_is_not_kept():
    size = _size()
    _steady(size, 60, lambda n: 0.5 if n <= 512 * KIB else 0.9)
    assert size.now == 512 * KIB
    size = _size()
    _steady(size, 60, lambda n: n / (512 * KIB))      # only the bytes count
    assert size.now == 256 * KIB
    for trip, larger, largest in ((0.99, 1.98, 4096), (0.99, 2.01, 256), (1.01, 2.02, 4096)):
        size = _size()                                # the other direction has to wait too
        _steady(size, 59, lambda n, t=trip, u=larger: t if n == 256 * KIB else u)
        assert size.now == 256 * KIB, trip            # never both faster and that slow
        assert size._largest == largest * KIB and bool(size.why) == (trip < 1)
    size = _size()
    _steady(size, 12, 0.99)
    _steady(size, 2, 1.5)                             # faster, but not fast enough to go on
    assert size.now == 512 * KIB
    _steady(size, 20, 1.5)
    assert size.now == 512 * KIB


def test_size_that_seemed_no_faster_is_tried_again():
    """Two frames may have been slow by chance. But each time it waits for longer."""
    size, tried = _size(), []
    for n in range(1600):                             # only the bytes count
        if size.now > 256 * KIB:
            tried.append(n)
        _steady(size, 1, lambda n: n / (2560 * KIB))
    assert [round(n / 100) for n in tried[::2]] == [1, 3, 7, 15] and len(tried) == 8
    for restart in (False, True):
        size = _size()
        _steady(size, 12, lambda n: n / (256 * KIB))
        if restart:
            size.hurry()
        _steady(size, 10, 1.0)
        assert size.now == (512 if restart else 256) * KIB
        _steady(size, 10, 1.0)
        assert size.now == (1024 if restart else 512) * KIB
        _steady(size, 10, 1.0)                        # faster this time: start over
        assert size.now == (2048 if restart else 1024) * KIB


def test_size_is_judged_by_full_frames_written_once():
    size = _size()
    _steady(size, 99, 1.0, payload=100 * KIB)
    _steady(size, 99, None)
    assert size.now == 256 * KIB
    _steady(size, 99, 1.0, payload=200 * KIB)         # nearly
    assert size.now > 256 * KIB


def test_size_that_was_given_is_not_exceeded():
    size = _size(700, 700)
    _steady(size, 99, 1.0)
    assert size.now == 700 * KIB


def test_larger_size_that_fails_is_not_tried_again():
    size = _size()
    _steady(size, 20, 1.0)
    assert size.now == 1024 * KIB
    size.unanswered(1000 * KIB, 1)
    assert size.now == 512 * KIB
    _steady(size, 99, 1.0)
    assert size.now == 512 * KIB


def test_larger_size_is_not_to_blame_for_a_frame_that_is_no_larger():
    size = _size()
    _steady(size, 20, 1.0)
    assert size.now == 1024 * KIB
    size.unanswered(300 * KIB, 1)
    assert size.now == 1024 * KIB


def test_smaller_frames_arrive_that_are_not_full():
    """As with data that compresses so well that a frame has all it may take in. Else it would
    stay with one segment."""
    size = _size()
    for times in (1, 2):
        size.unanswered(70 * KIB, times)
    for _ in range(2):
        size.arrived(20 * KIB, 1.0)
    assert size.now == 256 * KIB


def test_limit_just_below_a_size_that_is_not_always_full():
    """Half of what failed isn't known to arrive."""
    size, failed = _size(), 0
    for payload in [250, 100, 110, 125, 64, 125, 64, 125, 64, 125] * 3:
        payload = min(payload * KIB, size.now)
        if payload > 105 * KIB:
            failed += 1
            size.unanswered(payload, 1)
            size.unanswered(payload, 2)
            payload = 64 * KIB
        size.arrived(payload, None)
    assert size.now == 64 * KIB and failed <= 4, failed


def test_large_frame_that_fails_after_something_small_had_to_wait():
    """The size has gone back before, so half of that isn't half of what failed."""
    size = _size()
    for _ in range(2):
        while size.now < 1024 * KIB:
            _steady(size, 1, 1.0)
        size.hurry()
        for times in (1, 2):
            size.unanswered(1024 * KIB, times)
        _steady(size, 4, 1.0)
    _steady(size, 99, 1.0)
    assert size.now == 512 * KIB


def test_first_frame_that_is_lost_by_chance():
    """As over RDP, if the peer was reading the frame before it. Then the link has no limit."""
    size = _size()
    for times in (1, 2):
        size.unanswered(256 * KIB, times)
    assert size.now == 64 * KIB
    for _ in range(2):
        size.arrived(size.now, 1.0)
    assert size.now == 256 * KIB                      # at once, not after 10 s, and not just half
    _steady(size, 99, 1.0)
    assert size.now > 256 * KIB


def test_first_size_that_fails():
    size = _size()
    size.unanswered(256 * KIB, 1)
    assert size.now == 256 * KIB                      # may just be lost
    size.unanswered(256 * KIB, 2)
    assert size.now == 64 * KIB
    for _ in range(2):
        size.arrived(size.now, 1.0)
    for times in (1, 2):
        size.unanswered(256 * KIB, times)
    _steady(size, 99, 1.0)
    assert size.now == 128 * KIB                      # half of what failed twice
    size.arrived(256 * KIB, None)                     # it came through after all
    _steady(size, 99, 1.0)
    assert size.now == 256 * KIB


def test_never_less_than_a_segment():
    """That can't be divided."""
    size = _size(100)
    for _ in range(2):
        for times in (1, 2):
            size.unanswered(100 * KIB, times)
        size.arrived(size.now, 3.0)
    _steady(size, 20, 3.0)
    assert size.now == 64 * KIB


def test_limit_just_above_what_arrives():
    """A frame that isn't quite full arrives, and a full one never does. Each time costs seconds,
    so don't go on trying."""
    for grown in (256, 1024):
        size = _size()
        _steady(size, 22 if grown > 256 else 0, 1.0)
        size.works = 0
        assert size.now == grown * KIB
        size.arrived(0.8 * size.now, None)
        for again in (False, True):
            for times in (1, 2):
                assert size.now == grown * KIB
                size.unanswered(size.now, times)
            assert size.now == 64 * KIB
            while size.now < size._good:
                _steady(size, 1, None)
            assert size.now == (grown // 2 if again else grown) * KIB
        _steady(size, 99, 1.0)
        assert size.now == grown // 2 * KIB


def test_limit_that_gets_lower():
    """As when somebody else takes over a remote session. Each time costs seconds."""
    size = _size()
    _steady(size, 1, 1.0)

    def lose(times):
        for _ in range(times):
            assert size.now == 256 * KIB
            size.unanswered(250 * KIB, 1)
            size.unanswered(250 * KIB, 2)
            assert size.now == 64 * KIB
            while size.now < size._good:
                _steady(size, 1, None)
    lose(CHANGED - 1)
    size.arrived(250 * KIB, None)                    # so that was chance
    lose(CHANGED)
    assert size.now == 128 * KIB
    _steady(size, 99, 1.0)
    assert size.now == size.works == 128 * KIB       # and it stays there
    for _ in range(CHANGED):                         # but may get lower still
        assert size._good == 128 * KIB
        size.now = 128 * KIB
        size.unanswered(128 * KIB, 2)
    assert size._good == 64 * KIB


def test_limit_that_gets_lower_with_frames_of_any_size():
    """What arrives just below the limit doesn't mean that those above were lost by chance."""
    size, failed = _size(), 0
    _steady(size, 1, 1.0)
    for payload in [140, 99, 110, 90, 130, 99, 120] * 9:
        payload = min(payload * KIB, size.now)
        if payload > 100 * KIB:
            failed += 1
            size.unanswered(payload, 2)
            payload = 64 * KIB
        size.arrived(payload, None)
    assert size._good == 64 * KIB and failed <= 2 * CHANGED, failed


def test_what_arrives_says_little_about_somewhat_larger_frames():
    for arrives, good in ((200, 128), (249, 128), (250, 256)):
        size = _size()
        _steady(size, 1, None, 200 * KIB)
        for _ in range(2):
            size.now = 256 * KIB
            size.unanswered(250 * KIB, 2)
            size.arrived((arrives if size._good > 128 * KIB else 1) * KIB, None)
        assert size._good == good * KIB, arrives


def test_size_that_worked_comes_back_soon():
    size = _size()
    _steady(size, 1, 0.1)
    size.unanswered(250 * KIB, 1)
    assert size.now == 256 * KIB
    size.unanswered(250 * KIB, 2)
    assert size.now == 64 * KIB
    size.arrived(64 * KIB, None)
    assert size.now == 128 * KIB
    size.arrived(128 * KIB, 0.1)
    assert size.now == 256 * KIB
    for _ in range(3):                                # however often that is only lost
        size.unanswered(size.works, 2)
        _steady(size, 2, None)
        assert size.now == size.works == 256 * KIB
    _steady(size, 120, 0.1)
    assert size.now > 256 * KIB


def test_small_frames_say_nothing_about_the_size():
    size = _size()
    for n in range(9):
        size.unanswered(64 * KIB, n)
    assert size.now == 256 * KIB


def test_large_frame_gets_more_time():
    """... than those before it took, or it is repeated for nothing."""
    size = _size()
    assert size.patience(256 * KIB) == 0              # nothing known yet
    size.arrived(4 * KIB, 9.0)                        # a small one says nothing about it
    assert size.patience(256 * KIB) == 0
    size.arrived(256 * KIB, 1.0)
    assert size.patience(256 * KIB) == 1.5
    assert size.patience(512 * KIB) == size.patience(4096 * KIB) == 3.0
    assert size.patience(128 * KIB) == 1.5 and size.patience(127 * KIB) == 0
    a, _ = _many(FrameSize(300, 300, 100))
    a.send.size._last = 300, 4.0
    _lose(a, 2.0)
    assert a.frame_due(7.9, False) == Due.NOTHING and a.frame_due(10.3, False) == Due.REPEAT



def test_late_source():
    """Its data isn't taken before it can go, as something more urgent may come."""
    a, b = _connected()
    a.send.late = b.send.late = True
    _queue(a, b"1", 1.0)
    _add(a, bytes(3000), 1.0)
    assert not a.segment_due(True, 9.0)                # not while that is on its way
    _tell(a, b, 9.0)
    _tell(b, a, 9.1)
    assert a.segment_due(False, 9.2)
    a.send.peer_hold = True                            # nor while it couldn't go
    assert not a.segment_due(False, 9.2) and not a.segment_due(True, 9.2)
    a.send.peer_hold = False
    a.send.source.take(5000)                           # withdrawn just now
    _put(a, b"")
    assert a.send.flight is None and a.frame_due(9.3, False) == Due.NOTHING
    _queue(a, b"2", 9.3)
    assert _data(_tell(a, b, 9.4)) == b"2"
    _tell(b, a, 9.5)
    a.send.closing = True
    _segment(a, 9.6)
    assert _tell(a, b, 9.6).flags & F_FIN
    _add(a, b"3", 9.7)                                 # too late
    _tell(b, a, 9.8)
    assert not a.segment_due(False, 99.0) and not a.send.has_undelivered


def _late(size):
    """-> two ends, and what makes segments of a late source, as often as it is time to, and
    says how many and if they were launched. Each takes ``used`` bytes, and has ``payload``."""
    a, b = _connected(a_opts=dict(size=FrameSize(size, size, 100)))
    a.send.late = True

    def make(ahead, now, used=100, payload=100):
        made = 0
        while a.segment_due(ahead, now):
            data = a.send.source.take(used)
            a.add_segment(len(data), data[:payload], False)
            made += 1
        return made, a.launch(now)
    return a, b, make


def test_frame_of_a_late_source_is_made_ahead_but_for_the_last_segment():
    a, b, make = _late(400)
    waiting = a.send.source._data
    waiting += bytes(1100)
    assert make(False, 2.0) == (4, True)
    _tell(a, b, 2.0)
    b.recv.take(None)
    assert make(True, 2.0) == (3, False) and make(True, 2.0) == (0, False)
    waiting[:0] = b"small"                            # goes first, as `Mux` does it
    _tell(b, a, 2.1)
    assert make(False, 2.1) == (1, True)
    assert _data(_tell(a, b, 2.1)) == bytes(300) + b"small" + bytes(95)

    assert len(waiting) < 400 and make(True, 2.1) == (0, False)   # may not fill one
    waiting += bytes(400 - len(waiting))
    a.send.peer_hold = True
    assert make(True, 2.1) == (0, False)
    a.send.peer_hold = False
    assert make(True, 2.1) == (1, False)              # the rest wouldn't

    a, b, make = _late(100)                           # no room for two
    a.send.source._data += bytes(1000)
    assert make(False, 2.0) == (1, True) and make(True, 2.0) == (0, False)


def test_less_data_in_a_frame_while_something_small_waits():
    for hurried, used, most, ahead in ((False, 600, 7, 5), (True, 600, 3, 1), (True, 300, 6, 4)):
        a, b, make = _late(400)
        a.send.hurried = hurried
        a.send.source._data += bytes(20_000)          # compresses well
        assert make(False, 2.0, used=used, payload=10) == (most, True)
        _tell(a, b, 2.0)
        b.recv.take(None)
        assert make(True, 2.0, used=used, payload=10) == (ahead, False)
        _tell(b, a, 2.1)
        assert make(False, 2.1, used=used, payload=10) == (most - ahead, True)
        assert len(a.send.in_flight()) == most


def test_more_that_comes_while_a_segment_is_filled_is_no_late_answer():
    """An app that sends in bulk, but only as much as the peer allows, answers what allows it
    more at once, though filling the frame takes long."""
    a, b = _connected()
    for i in range(5):
        now = 2.0 + i
        _queue(a, b"go on", now - 1)
        _tell(a, b, now)
        assert b.reply_wait(now) > 0, i
        _add(b, bytes(300), now + 0.001)
        assert b.segment_due(False, now + 0.2)
        _add(b, bytes(300), now + 0.2)
        raw = b.send.source.take(1000)
        _put(b, raw)
        _tell(b, a, now + 0.3)
        a.recv.take(None)
        _tell(a, b, now + 0.4)


def test_refusal_does_not_replace_the_answer_to_a_peer_that_fits():
    b = _wants(False, "recv", "send")
    _tell(_wants(True, "pipe", "pipe"), b, 1.0)
    b.frame_written(b.build_frame(Due.NOW, 1.0), False, 1.0)     # clipboard busy
    right = _wants(True, "send", "recv")
    _tell(right, b, 1.1)
    assert _tell(b, right, 1.2).flags == F_SYN | F_ACK


def test_request_from_another_peer():
    """It only ends the connection if our peer no longer answers."""
    a, b = _connected()
    syn = Frame(flags=F_SYN, session=99 << 32, tx=1)
    b.on_frame(syn, None, 5.0)
    assert _tell(b, a, 5.0).flags & F_PING
    _tell(a, b, 5.5)
    assert b.check_alive(50.0) and b.frame_due(5.6, False) == Due.NOTHING

    _queue(a, b"x", 48.0)
    _tell(a, b, 49.0)
    b.on_frame(syn, None, 50.0)                       # and now it is gone
    b.frame_written(b.build_frame(Due.NOW, 50.0), True, 50.0)
    b.on_frame(syn, None, 54.0)                       # repeating it gains no time
    assert b.check_alive(80.9) and not b.check_alive(81.1)
    assert "restarted" in b.error and b.rst_reason    # in case it was only slow


def test_peer_gets_the_time_to_answer_after_another_ones_request():
    a, b = _connected()
    for now in range(2, 12):                          # b measures short round trips
        _queue(b, b"x", now - 1)
        _tell(b, a, now)
        _tell(a, b, now + 0.01)
    assert b.timer.timeout() < 0.5
    _queue(b, b"y", 20.0)
    for now in (20, 21, 22, 24, 28):                  # b's repeats get rare
        b.frame_written(b.build_frame(Due.REPEAT, now), True, now)
    assert b.frame_due(29.0, False) == Due.NOTHING
    b.on_frame(Frame(flags=F_SYN, session=99 << 32, tx=1), None, 29.0)
    for now in range(29, 39):                         # our clipboard is busy
        assert b.check_alive(now) and b.frame_due(now, False) == Due.NOW
        b.frame_written(b.build_frame(Due.NOW, now), False, now)
    b.frame_written(b.build_frame(Due.NOW, 39.0), True, 39.0)
    assert b.frame_due(40.0, False) == Due.REPEAT     # soon again
    assert b.check_alive(39.0 + 15)                   # and now theirs
    _tell(a, b, 54.5, a.frame_due(54.5, False))
    assert b.check_alive(80.0) and b.error is None


def test_silent_peer_and_reset():
    a, b = _connected()
    assert a.check_alive(61.0) and not a.check_alive(62.0)
    assert "no response" in a.error
    f = a.build_rst()
    assert f.flags & F_RST
    b.on_frame(f, None, 62.0)
    assert "reset by peer: no response" in b.error and b.rst_reason is None


KEEP = {"keep_copy": 600}


def _writes(p, start, end, clobbered=False):
    """Looks once a second -> the frames ``p`` writes meanwhile, which nobody answers."""
    out = []
    for now in range(start, end):
        if not p.check_alive(now):
            break
        due = p.frame_due(now, clobbered and now == start)
        if due != Due.NOTHING:
            out.append(p.build_frame(due, now))
            p.frame_written(out[-1], True, now)
    return out


def test_idle_connection_leaves_what_was_copied_alone_for_a_while():
    for mine, theirs, until in ((600, 600, 602), (600, 5, 7), (5, 600, 7), (600, None, 602),
                                (None, 5, 7), (0, 600, 2), (600, 0, 2)):
        a, _ = _connected(a_opts={"keep_copy": mine}, b_opts={"keep_copy": theirs})
        a.copied_at = 2.0
        assert _writes(a, 2, until, clobbered=True) == []
        assert _writes(a, until, until + 12)[0].flags & F_PING, (mine, theirs)
        assert len(_writes(a, until + 12, until + 100)) > 1 and "no response" in a.error

    a, _ = _connected(a_opts={"keep_copy": None}, b_opts={"keep_copy": None})
    a.copied_at = 2.0
    assert _writes(a, 2, 10**5, clobbered=True) == [] and a.error is None


def test_invalid_time_to_keep_a_copy():
    for value in (b"", b"1", bytes(9), struct.pack(">d", float("nan")), struct.pack(">d", -1)):
        b = _protocol(False, 1.0, **KEEP)
        b.on_frame(Frame(flags=F_SYN, session=7 << 32, tx=1, payload=pack_options(
            {OPT_YIELD: value})), None, 1.0)
        _tell(b, _protocol(True, 1.0), 1.0)
        b.on_frame(Frame(flags=F_ACK, session=b.session, tx=2, echo=1), None, 1.1)
        b.copied_at = 1.1
        assert b.state == State.ESTABLISHED and not b.yielding(1.2), value


def test_another_copy_is_kept_as_long():
    a, _ = _connected(a_opts=KEEP, b_opts=KEEP)
    for now in (2, 500, 1000):
        a.copied_at = float(now)
        assert _writes(a, now, now + 498, clobbered=True) == []
    assert _writes(a, 1498, 1599) == [] and _writes(a, 1600, 1612)


def test_nothing_yields_before_it_is_connected():
    a, b = _protocol(True, 1.0, **KEEP), _protocol(False, 1.0, **KEEP)
    _tell(a, b, 1.0)
    b.copied_at = 1.0
    assert b.state == State.SYN_RCVD and not b.yielding(2.0)


def test_replaced_probe_is_not_written_again():
    a, _ = _connected(a_opts=KEEP, b_opts=KEEP)
    assert [f.flags & F_PING for f in _writes(a, 2, 13)] == [F_PING]
    a.copied_at = 13.0
    assert _writes(a, 13, 613, clobbered=True) == [] and a.error is None


def test_lost_peer_is_noticed_once_nothing_copied_is_in_the_way():
    a, _ = _connected(a_opts=KEEP, b_opts=KEEP)
    assert len(_writes(a, 2, 100)) > 3 and "no response" in a.error  # as without it

    for sends in (True, False):                # it has something to send; a frame is back
        a, _ = _connected(a_opts=KEEP, b_opts=KEEP)
        a.copied_at = 2.0
        assert _writes(a, 2, 500) == []
        if sends:
            _queue(a, b"x", 500.0)
        else:
            a.copied_at = None
        assert len(_writes(a, 501, 558)) > 3 and a.error is None   # gets its full time
        _writes(a, 558, 570)
        assert "no response" in a.error


def test_what_has_to_be_said_replaces_what_was_copied():
    def connected():
        a, b = _connected(a_opts=KEEP, b_opts=KEEP)
        a.copied_at = b.copied_at = 900.0
        assert a.check_alive(1000.0) and b.check_alive(1000.0)
        return a, b

    a, b = connected()                          # data, and its ACK
    _queue(a, b"x", 1000.0)
    assert _data(_tell(a, b, 1001.0)) == b"x"
    assert not _tell(b, a, 1001.1).flags & F_PING
    assert _writes(a, 1002, 1100) == _writes(b, 1002, 1100) == []

    a, b = connected()                          # an answer: the peer doesn't see the copy
    b.copied_at = None
    _tell(b, a, 1000.0 + 11, Due.REPEAT)
    _tell(a, b, 1011.1)

    a, b = connected()                          # the peer was full
    a.send.peer_hold = True
    _add(a, b"x", 1000.0)
    assert _writes(a, 1000, 1001)[0].flags & F_PING       # it may have room by now
    assert len(_writes(a, 1001, 1100)) > 3 and "no response" in a.error

    a, b = connected()                          # someone else wants to connect
    _tell(_protocol(True, 1.0), b, 1000.0)
    assert _writes(b, 1000, 1100)[0].flags & F_PING and "restarted" in b.error

    a, b = connected()                          # one side ends: we may be waited for
    a.send.closing = True
    assert _segment(a, 1001.0) is not None
    _tell(a, b, 1001.0)
    _tell(b, a, 1001.1)
    for p in (a, b):
        assert _writes(p, 1002, 1100)[0].flags & F_PING and "no response" in p.error


def test_pause_grows_while_it_is_quiet():
    assert [adaptive_poll(0.03, 1.0, quiet) for quiet in (0, 1.99, 2, 10, 20, 1e6)] == \
        [0.03, 0.03, 0.1, 0.5, 1.0, 1.0]
    assert adaptive_poll(0.5, 1.0, 3) == 0.5            # never shorter than what was asked for
    assert adaptive_poll(0.5, 0.1, 1e6) == adaptive_poll(0.5, 0.5, 1e6) == 0.5


def test_what_counts_as_quiet():
    a, b = _protocol(True, 1.0), _protocol(False, 1.0)
    assert [b.quiet(now) for now in (5, 6, 100)] == [0, 1, 95]     # nobody there yet
    assert a.quiet(5) == a.quiet(90) == 0                           # it waits for an answer
    _tell(a, b, 100.0)
    assert b.quiet(100.0) == b.quiet(105.0) == 0
    assert a.quiet(104.9) == 0
    _tell(b, a, 105.0)
    _tell(a, b, 105.1)
    for p in (a, b):
        assert p.quiet(105.2) < 0.3 and p.quiet(108) > 2.8

    _add(a, b"x", 110.0)                        # the app wants to send something,
    assert a.quiet(110.0) == 0
    assert _segment(a, 110.1)
    _tell(a, b, 110.1)                          # which hasn't been acknowledged
    assert a.quiet(110.5) == 0 and a.quiet(112) == 0
    assert b.quiet(110.2) == 0                  # it owes the ACK
    _tell(b, a, 110.3)
    assert b.quiet(111.1) == 1.0                # since it got something
    assert a.quiet(113) == 1 and a.quiet(114) == 2

    ping = _tell(a, b, 124.0, Due.REPEAT)       # is the other side still there?
    assert ping.flags & F_PING and a.quiet(124.1) == b.quiet(124.1) == 0
    _tell(b, a, 124.2)
    assert a.quiet(124.3) > 9 and b.quiet(124.3) > 11       # that changes nothing

    a.send.peer_hold = True                     # it has to wait for the other side
    _add(a, b"x", 125.0)
    assert a.quiet(128) == a.quiet(133) == 0


def test_not_quiet_once_a_full_side_has_room_again():
    """The other one has data waiting, and sends it at once."""
    a, b = _connected()
    _queue(a, bytes(50), 1.0)
    _tell(a, b, 2.0)
    assert _tell(b, a, 2.1).flags & F_HOLD
    assert b.quiet(8) == 6
    b.recv.take(10)
    assert not b.data_read() and b.quiet(9) == 7       # not yet
    b.recv.take(30)
    assert b.data_read()
    _tell(b, a, 10.1)
    assert b.quiet(10.5) == 0 and b.quiet(11) == 0.5


def test_quiet_once_a_peer_has_not_answered_for_long():
    """What an earlier run has left may be there for hours."""
    b = _protocol(False, 1.0)
    syn = Frame(flags=F_SYN, src=ROLE_ACTIVE, session=5 << 32, tx=1)
    b.on_frame(syn, None, 100.0)
    b.build_frame(Due.NOW, 100.0)
    assert b.quiet(101) == b.quiet(130) == 0
    assert b.quiet(131) == 1 and b.quiet(200) == 70
    assert b.frame_due(200, False) == Due.NOTHING
    syn = Frame(flags=F_SYN, src=ROLE_ACTIVE, session=5 << 32, tx=2)
    b.on_frame(syn, None, 201.0)                        # it is alive after all
    assert b.quiet(201.1) == 0


def test_nothing_is_quiet_once_a_side_has_ended_its_stream():
    a, b = _connected()
    assert a.quiet(2) == a.quiet(2) and a.quiet(10) > 7 and b.quiet(2) == 0 and b.quiet(10) > 7
    a.send.closing = True
    assert _segment(a, 11.0) is not None
    _tell(a, b, 11.0)
    _tell(b, a, 11.1)
    for p in (a, b):
        assert p.quiet(12) == p.quiet(40) == 0


def test_link_knows_since_when_there_is_something_copied():
    for tokens in (True, False):
        slot = SharedSlot()
        link = FrameLink(Slot(slot, tokens=tokens), ROLE_ACTIVE, None, 15)
        theirs = Frame(flags=F_ACK, src=1, session=7, tx=1).pack()
        was = None
        for held, copied, new in (
                (None, False, False), (b"copied", True, True), (b"copied", True, False),
                (b"again", True, True), (theirs, False, False), (b"again", True, True),
                (b"", True, True),                         # e.g. an image
                (b"CS1:garbage", False, False), (b"copied", True, True)):
            if held is not None:
                slot.write(held)
            time.sleep(0.001)
            now = time.monotonic()
            link.read()
            assert (link.copied_at is not None) == copied, (held, tokens)
            if copied:
                assert link.copied_at >= now if new else link.copied_at == was, (held, tokens)
            was = link.copied_at
            link.read()
            assert link.copied_at == was
        assert link.write(Frame(flags=F_ACK, session=7, tx=1)) and link.copied_at is None
        link.read()
        assert link.copied_at is None


def test_transport_in_memory():
    t = InMemoryTransport(SharedSlot())
    assert t.read() is None and t.read(2) is None
    t.write(b"abc")
    assert [t.read(n) for n in (None, 0, 2, 3, 4)] == [b"abc", b"", b"ab", b"abc", b"abc"]


def test_transport_that_only_has_the_methods():
    class Plain:
        def __init__(self):
            self.read, self.write, self.token = slot.read, slot.write, slot.token

    slot = Slot(SharedSlot())
    link = FrameLink(Plain(), ROLE_ACTIVE, None, 15)
    slot.write(Frame(flags=F_ACK, src=1, session=7, tx=5).pack())
    assert link.read().tx == 5
    assert link.write(Frame(flags=F_ACK, session=7, tx=1))
    link.transport.read = None                  # so it doesn't read its own frame
    assert link.read() is None


def test_link_writes_what_the_slot_can_hold_and_reads_anything():
    for holds in Holds:
        slot = Slot(SharedSlot())
        slot.holds = holds
        link = FrameLink(slot, ROLE_ACTIVE, None, 15)
        for tx, encoding in enumerate(KNOWN, 2):
            assert link.write(Frame(flags=F_ACK, session=7, tx=1))
            assert slot.read().startswith(FOR[holds].tag)
            slot.write(Frame(flags=F_ACK, src=1, session=7, tx=tx).pack(encoding=encoding))
            assert link.read().tx == tx


def test_link_reads_no_more_than_the_longest_frame():
    class Parts(Slot):
        def read(self, n=None):
            asked.append(n)
            return super().read(n)

    longest = Frame(flags=F_DATA, src=1, session=7, tx=1, payload=bytes(3000)).pack()
    with mock.patch("clipstream.link.MAX_FRAME", len(longest)):
        for tokens in (True, False):
            slot, asked = SharedSlot(), []
            link = FrameLink(Parts(slot, tokens=tokens), ROLE_ACTIVE, None, 15)
            for foreign in (b"x" * 9000, longest + b"x"):
                slot.write(longest)
                assert link.read().tx == 1 and not link.take_clobbered()
                slot.write(foreign)
                assert link.read() is None and link.take_clobbered()
                assert link.copied_at is not None and not link.undecodable
            assert asked == [len(longest) + 1] * 4


def test_link_has_room_for_all_frames():
    packet = len(unwrap(Frame(flags=F_DATA).pack(Cipher(b"x")))) + MAX_MTU
    for encoding in KNOWN:
        assert len(wrap(bytes(packet), encoding)) <= MAX_FRAME


def test_clobbered_frame_is_not_rewritten_twice():
    slot = Slot(SharedSlot())
    slot.slot.write(b"a human pressed ctrl+c")
    c = Connection(slot, active=True, **{**FAST, "rtx_base": 60, "rtx_cap": 60})
    c._step()
    assert slot.writes == 1  # the SYN, which was due anyway
    c._step()
    assert slot.writes == 1


if __name__ == "__main__":
    main(globals())
