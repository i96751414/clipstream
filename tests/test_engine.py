"""The engine's parts on their own: no threads, no sleeping."""
import random
import struct
import threading
import time
import zlib
from unittest import mock

from _util import FAST, Slot, main

from clipstream.buffers import ReceiveBuffer, SendBuffer, SendQueue
from clipstream.encoding import FOR, KNOWN, unwrap, wrap
from clipstream.frame import (
    F_ACK, F_DATA, F_FIN, F_HOLD, F_PING, F_RST, F_SYN, F_ZLIB, Frame, OPT_SERVICE,
    OPT_YIELD, ROLE_ACTIVE, pack_options,
)
from clipstream.link import FrameLink, MAX_FRAME
from clipstream.pacing import adaptive_poll
from clipstream.protocol import Due, Protocol, State
from clipstream.secure import Cipher
from clipstream.segment import MAX_MTU, unpack
from clipstream.stream import Connection
from clipstream.timer import RetransmitTimer
from clipstream.transport import Holds, InMemoryTransport, SharedSlot


def _protocol(active, timeout, **kw):
    source = SendQueue(threading.RLock(), 2000)
    return Protocol(active, SendBuffer(100, 1000, source, max_delay=0.01),
                    ReceiveBuffer(50), RetransmitTimer(timeout, 8.0, 0.01),
                    idle_timeout=60, linger=1.0, io_timeout=15, rewrite_pause=0.5, **kw)


def _tell(src, dst, now, due=Due.NOW):
    """``src`` writes the frame it owes and ``dst`` reads it."""
    assert src.frame_due(now, False) == due
    f = src.build_frame(due, now)
    src.frame_written(f, True, now)
    data = f.payload if dst.wants_data(f) else None
    dst.on_frame(f, data, now)
    return f


def _add(p, data, now):
    """The app sends ``data``."""
    p.send.source.add(memoryview(data))
    p.data_queued(now)


def _segment(p, now, ahead=False):
    """Make the next segment if it is time to. -> its data, or None"""
    if not p.segment_due(ahead, now):
        return None
    raw = p.send.source.take(1000)
    p.add_segment(len(raw), raw, F_DATA if raw else 0)
    return raw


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
        b.add_segment(0, payload, F_DATA if payload else 0)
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
    a.add_segment(0, bytes(100_000), F_DATA)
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
    assert _tell(a, b, 1.105).payload == b"x"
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
        while b.send.current or b.send.has_unsent:   # get the rest across
            now += 0.1
            if _segment(b, now):
                _tell(b, a, now)
            _tell(a, b, now + 0.01)
        return wait > 0, f.payload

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
    replaced meanwhile, a read by an end that ``hangs`` is given up after 5 s."""

    def __init__(self, active, hangs=False, delay=0.04):
        self.p, self.hangs, self.delay = _protocol(active, 1.0), hangs, delay
        self.coming, self.text, self.fetching = [], None, None
        self.now, self.busy, self.hung = 1.0, 0.0, 0

    def step(self, now, peer, lost=lambda: False):
        self.now = now
        while self.coming and self.coming[0][0] <= now:
            self.text = self.coming.pop(0)[1]
        if now < self.busy:
            return
        p = self.p
        if self.fetching is None and self.text is not None:
            self.fetching, self.busy = self.text, now + 0.08
            return
        if self.fetching is not None:
            if self.fetching is not self.text and self.hangs:
                self.fetching, self.busy = None, now + 5.0
                self.hung += 1
                return
            f, self.text, self.fetching = self.text, None, None
            p.on_frame(f, f.payload if p.wants_data(f) else None, now)
            if p.reply_wait(now):
                self.busy = now + p.reply_wait(now)
                return
        _segment(p, now)
        due = p.frame_due(now, False)
        if due != Due.NOTHING:
            f = p.build_frame(due, now)
            p.frame_written(f, True, now)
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
    for after in (0.02, 0.035, 0.05, 0.07):
        a, b = RdpEnd(True, hangs=True), RdpEnd(False)
        took = _requests(a, b, 30, after)
        assert a.hung == 1, (after, a.hung)
        assert max(took[5:]) < 0.6, took
    a, b = RdpEnd(True, hangs=True), RdpEnd(False)
    _requests(a, b, 30, 0.0)
    assert a.hung == 0                    # the ACK and the answer share a frame
    a, b = RdpEnd(True), RdpEnd(False)
    _requests(a, b, 5, 0.03)
    a.hangs = True
    _requests(a, b, 30, 0.03)
    assert a.hung == 2                    # the first one may have been an accident


def test_healthy_links_rarely_make_us_wait():
    for delay, loss, n in ((0.04, 0.05, 200), (0.2, 0.03, 200), (1.6, 0.0, 30)):
        learned = 0
        for seed in range(10):
            random.seed(seed)
            a, b = RdpEnd(True, delay=delay), RdpEnd(False, delay=delay)
            _requests(a, b, n, 0.03, lost=lambda: random.random() < loss)
            learned += a.p._spacing.pause > 0 or b.p._spacing.pause > 0
        assert learned <= (loss > 0), (delay, learned)
    random.seed()  # or chance would be the same for all tests after this, in every run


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
    b.on_frame(f, f.payload, now + 0.05)
    assert b.frame_due(now + 0.06, False) == Due.NOTHING
    _add(b, b"3", now + 0.13)
    _segment(b, now + 0.13)
    f = b.build_frame(Due.NOW, now + 0.13)
    b.frame_written(f, True, now + 0.13)
    assert b.frame_due(now + 0.14, True) == Due.NOW

    # Preparing the next segment never waits.
    _add(b, bytes(1000), now + 0.14)
    assert _segment(b, now + 0.14, ahead=True) == bytes(1000)


def test_what_counts_as_stuck():
    def pause(second=b"!", clobbered=False, silent=5.0, crossing=False, again=False,
              busy=False, srtt=0.1, before=0.0, prompt=0):
        """... after a second frame, written soon after the first"""
        a, b = _connected()

        def write(now, clobbered=False, ok=True):
            b._owe_now = True
            assert b.frame_due(now, clobbered) == Due.NOW
            b.frame_written(b.build_frame(Due.NOW, now), ok, now)

        def read(tx, now):
            """b hears from a peer that has read its frame ``tx``"""
            b.on_frame(Frame(flags=F_ACK, session=a.session, tx=90 + tx, echo=tx, ack=1),
                       None, now)

        _queue(a, b"?", 9.0)
        _tell(a, b, 10.0)
        b.timer.srtt = srtt
        write(10.02)
        if second:
            _queue(b, second, 9.0)
        b._spacing.pause, b._spacing.prompt = before, prompt
        write(10.05 + before, clobbered, ok=not busy)
        hasty = b._tx
        if crossing:
            read(hasty - 1, 10.06)
        if again or busy:
            write(13.0)
        if again:
            write(13.05)
        read(b._tx, 10.05 + before + silent)
        return b._spacing.pause

    assert pause() == 0.05
    assert pause(before=0.05) == 0.1    # that wasn't enough
    assert pause(before=0.05, srtt=0.09) == 0.09
    assert pause(silent=2.0) == 0
    assert pause(srtt=1.3) == 0         # nothing unusual then
    assert pause(prompt=3) == 0         # it usually works
    assert pause(prompt=2) == 0.05
    assert pause(second=b"") == 0       # the peer had nothing to answer
    assert pause(clobbered=True) == 0   # the first one wasn't there any more
    assert pause(busy=True) == 0        # it wasn't written until much later
    assert pause(crossing=True) == 0.05  # what came was written before it got stuck
    assert pause(again=True) == 0.05    # it counts from the first such frame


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
                b.on_frame(f, f.payload if b.wants_data(f) else None, i / 100)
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
    b.on_frame(f, b"x", 2.2)                          # resurfaces: tx is old
    assert bytes(b.recv.unread) == b"x" and b.frame_due(2.2, False) == Due.NOTHING
    f.tx += 100                                       # repeated by the peer
    assert not b.wants_data(f)
    b.on_frame(f, None, 9.0)
    assert bytes(b.recv.unread) == b"x" and b.frame_due(9.0, False) == Due.NOW


def test_segment_after_a_missing_one_is_not_taken():
    """Our peer never sends one before the last has arrived. If it did, we would lose that."""
    _, b = _connected()
    session, tx = b.session, b._peer_tx

    def comes(seq, data, flags=F_ACK | F_DATA):
        nonlocal tx
        tx += 1
        f = Frame(flags, session=session, seq=seq, payload=data, tx=tx)
        b.on_frame(f, data if b.wants_data(f) else None, 2.0)

    comes(1, b"two")
    comes(1, b"two", F_ACK | F_DATA | F_FIN)
    assert (b.recv.next_seq, b.recv.eof, b.recv.unread) == (0, False, b"")
    comes(0, b"one ")
    comes(1, b"two", F_ACK | F_DATA | F_FIN)
    assert (b.recv.next_seq, b.recv.eof, b.recv.unread) == (2, True, b"one two")


def test_compressed_segment_that_is_cut_off_is_invalid():
    packed = zlib.compress(b"data" * 100)
    assert unpack(packed, F_ZLIB) == b"data" * 100
    for n in range(len(packed)):
        assert unpack(packed[:n], F_ZLIB) is None, n


def test_full_receiver_pauses_the_sender():
    a, b = _connected()
    _queue(a, bytes(60))
    _tell(a, b, 2.0)
    assert _tell(b, a, 2.1).flags & F_HOLD
    _queue(a, b"more")
    assert a.send.current is None and a.frame_due(2.2, False) == Due.NOTHING
    b.recv.take(20)
    assert not b.data_read()                         # still more than half full
    b.recv.take(None)
    assert b.data_read()
    _tell(b, a, 2.3)
    assert _segment(a, 2.4) is None and a.send.current is not None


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
        b.on_frame(f, f.payload, now)
        answer = _tell(b, a, now + 0.1)               # not left without an answer
        assert answer.flags & F_HOLD and answer.ack == first.ack
        assert len(b.recv.unread) == 60
    b.recv.take(None)                                 # and nothing is lost
    assert b.data_read()
    f = a.build_frame(Due.NOW, 3.0)
    b.on_frame(f, f.payload, 3.0)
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
            a.add_segment(0, bytes(acked), F_DATA)
            _tell(a, b, 1.5)
            b.recv.take(None)
            _tell(b, a, 1.6)
        a.add_segment(0, bytes(payload), F_DATA)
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
    a.add_segment(0, b"", 0)
    assert a.send.current is None and a.frame_due(9.3, False) == Due.NOTHING
    _queue(a, b"2", 9.3)
    assert _tell(a, b, 9.4).payload == b"2"
    _tell(b, a, 9.5)
    a.send.closing = True
    _segment(a, 9.6)
    assert _tell(a, b, 9.6).flags & F_FIN
    _add(a, b"3", 9.7)                                 # too late
    _tell(b, a, 9.8)
    assert not a.segment_due(False, 99.0) and not a.send.has_undelivered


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
        b.add_segment(len(raw), raw, F_DATA)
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
    assert _tell(a, b, 1001.0).payload == b"x"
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
