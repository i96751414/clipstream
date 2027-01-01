"""Failure modes of the clipboard wire: loss, delay, leftovers, dead peers."""
import threading
import time

from _util import (FAST, LOSSY, Slot, connect, copy, main, one_way, pair, raises, rand_bytes,
                   synced_pair, wait_for)

from clipstream.buffers import SendQueue
from clipstream.frame import (F_ACK, F_DATA, F_FIN, F_RST, F_SYN, Frame)
from clipstream.protocol import State
from clipstream.segment import MAX_MTU, MIN_MTU, SegmentPacker
from clipstream.stream import HOLD_BACK, Connection, ConnectionError, ConnectionTimeout
from clipstream.transport import SharedSlot, TransportBusy


# -- loss and timing ---------------------------------------------------------
def test_lost_acks_oneway():
    """A lost pure ACK must be repeated when the duplicate segment arrives."""
    class DropAcks(Slot):
        n = dropped = 0

        def write(self, text):
            f = Frame.unpack(text)
            if not f.flags & (F_DATA | F_SYN | F_FIN):
                self.n += 1
                if self.n % 3 == 0:
                    self.dropped += 1
                    text = b"a human pressed ctrl+c"
            super().write(text)

    for tokens in (True, False):
        s = SharedSlot()
        tb = DropAcks(s, tokens=tokens)
        one_way(Slot(s, tokens=tokens), tb, rand_bytes(40_000), mtu=1024, **LOSSY)
        assert tb.dropped > 5


def test_silently_lost_frames():
    """Frames that vanish without a trace (failed sync), both directions."""
    class Lossy(Slot):
        n = 0

        def write(self, text):
            self.n += 1
            if self.n % 4:
                super().write(text)

    s = SharedSlot()
    one_way(Lossy(s), Lossy(s), rand_bytes(30_000), mtu=1024, **LOSSY)


def test_oneway_noise():
    import random
    for seed in range(4):
        rng, s, stop = random.Random(seed), SharedSlot(), threading.Event()

        def noise():
            while not stop.wait(rng.uniform(0.01, 0.04)):
                s.write(b"garbage %f" % rng.random())

        threading.Thread(target=noise, daemon=True).start()
        try:
            one_way(Slot(s), Slot(s), rand_bytes(12_000), mtu=512, **LOSSY)
        finally:
            stop.set()


def test_slow_clipboard():
    """Round trip (~4 ops) well above the initial retransmit timeout."""
    for tokens in (True, False):
        s = SharedSlot()
        ta = Slot(s, 0.05, tokens)
        a, _, _ = one_way(ta, Slot(s, 0.05, tokens), rand_bytes(60_000),
                          mtu=4096, rtx_base=0.1, rtx_cap=2.0)
        assert ta.writes < 2 * a._send.next_seq + 5, (ta.writes, a._send.next_seq)


def test_retransmit_timeout_adapts():
    """On a delayed link only the first segments may be sent needlessly."""
    ta, tb = synced_pair(0.15)
    a, _, _ = one_way(ta, tb, rand_bytes(60_000), mtu=4096, rtx_base=0.05,
                      rtx_cap=0.1)
    assert a._protocol.timer.srtt > 0.25
    assert ta.writes < 1.5 * a._send.next_seq + 8, (ta.writes, a._send.next_seq)


def test_sync_that_skips_unchanged_text():
    """Retransmissions must differ textually or sync tools won't relay them."""
    ta, tb = synced_pair(0.01)
    real, state = tb.slot.write, {"n": 0}

    def drop_some(text):     # the peer->b direction loses every 3rd update
        state["n"] += 1
        if state["n"] % 3:
            real(text)
    tb.slot.write = drop_some
    one_way(ta, tb, rand_bytes(20_000), mtu=1024, **LOSSY)


def test_frame_masked_by_own_token():
    """Peer's frame lands between our write() and the token() after it."""
    s = SharedSlot()

    class Racy(Slot):
        armed = False

        def write(self, text):
            super().write(text)
            f = Frame.unpack(text)
            if self.armed and f.flags & F_DATA:
                self.armed = False
                s.write(Frame(flags=F_ACK, src=1, session=f.session,
                              ack=f.seq + 1, tx=1000, echo=f.tx).pack())

    ta = Racy(s)
    a = Connection(ta, active=True, **FAST)
    b = Connection(Slot(s), active=False, **FAST)
    b.start(); a.connect(5); b.connect(5)
    b._stop.set(); b._thread.join()  # only the injected ACK can answer
    ta.armed = True
    writes = ta.writes
    a.send(b"x")
    wait_for(lambda: a.bytes_acked == 1, 1.0)
    assert ta.writes == writes + 1, "retransmitted although the ACK was there"
    a._stop.set()


# -- leftovers from earlier runs ------------------------------------------------
def _leftovers():
    old = (777 << 32) | 5
    yield "SYN", Frame(flags=F_SYN, src=0, session=777 << 32, tx=3)
    yield "SYN-ACK", Frame(flags=F_SYN | F_ACK, src=1, session=old, tx=1)
    for src in (0, 1):
        yield "DATA", Frame(flags=F_DATA | F_ACK, src=src, session=old, tx=9,
                            payload=b"STALE")
        yield "FIN", Frame(flags=F_FIN | F_ACK, src=src, session=old, tx=9)
        yield "ACK", Frame(flags=F_ACK, src=src, session=old, ack=17, tx=99)
        yield "RST", Frame(flags=F_RST | F_ACK, src=src, session=old, tx=9)


def test_leftover_frames_ignored():
    for name, f in _leftovers():
        for tokens in (True, False):
            s = SharedSlot()
            s.write(f.pack())
            b = Connection(Slot(s, tokens=tokens), active=False, **FAST)
            b.start()
            time.sleep(0.03)
            a = Connection(Slot(s, tokens=tokens), active=True, **FAST)
            a.connect(5); b.connect(5)
            a.send(b"fresh"); b.send(b"reply")
            assert b.recv_exact(5, timeout=5) == b"fresh", name
            assert a.recv_exact(5, timeout=5) == b"reply", name
            a.send_eof(); b.send_eof()
            assert a.wait_sent(5) and b.wait_sent(5), name
            a.shutdown(); b.shutdown()


def test_foreign_session_ignored_while_connected():
    a, b = pair()
    s = b._link.transport.slot
    for flags in (F_DATA | F_ACK, F_FIN | F_ACK, F_RST | F_ACK):
        s.write(Frame(flags=flags, src=0, session=(777 << 32) | 5, tx=10**6,
                      payload=b"STALE").pack())
        time.sleep(0.05)
    a.send(b"real")
    assert b.recv(timeout=2) == b"real"
    a.abort(); b.abort()


def test_ghost_syn_is_not_a_connection():
    s = SharedSlot()
    s.write(Frame(flags=F_SYN, src=0, session=777 << 32, tx=1).pack())
    b = Connection(Slot(s), active=False, **FAST)
    raises(ConnectionTimeout, b.connect, 0.3)
    b.abort()


def test_active_giving_up_frees_passive():
    s = SharedSlot()
    s.write(b"nothing yet")
    b = Connection(Slot(s), active=False, **FAST)
    b.start()
    b._protocol.on_frame(Frame(flags=F_SYN, session=9 << 32, tx=1), None, 0.0)
    b._protocol.on_frame(Frame(flags=F_RST | F_ACK, session=9 << 32, tx=2), None, 0.0)
    assert b._protocol.state == State.LISTEN and b._protocol.error is None
    b.abort()


# -- clipboard trouble -------------------------------------------------------------
def test_transient_clipboard_failures():
    class Flaky(Slot):
        n = 0

        def _busy(self):
            self.n += 1
            return self.n % 5 == 0

        def read(self, n=None):
            return None if self._busy() else super().read(n)

        def write(self, text):
            if self._busy():
                # The second is what the system may say, as with too many open files.
                raise (TransportBusy, OSError)[self.n % 2]("locked by another program")
            super().write(text)

    s = SharedSlot()
    one_way(Flaky(s), Flaky(s), rand_bytes(40_000), mtu=1024)


def test_image_copied_over_a_frame_is_noticed():
    """Like any other foreign content, without waiting for the timeout."""
    class Imaged(Slot):
        armed = False

        def write(self, text):
            super().write(text)
            if self.armed:
                self.armed = False
                threading.Timer(0.05, self.slot.write, (b"",)).start()

    for tokens in (True, False):
        s = SharedSlot()
        ta = Imaged(s, tokens=tokens)
        a, b = connect(ta, Slot(s, tokens=tokens), rtx_base=5.0, rtx_cap=5.0)
        _kill(b)                           # so that the frame stays there, unread
        time.sleep(0.05)
        writes, ta.armed = ta.writes, True
        a.send(b"x")
        wait_for(lambda: ta.writes == writes + 2, 2.0)
        time.sleep(0.1)
        assert ta.writes == writes + 2     # and only rewritten once
        a._stop.set()


def test_clipboard_that_is_always_cleared():
    """By another program, right after each write. We must not flood it."""
    class Cleared(Slot):
        def write(self, text):
            super().write(text)
            threading.Timer(0.002, self.slot.write, (b"",)).start()

    for pause, least, most in ((0.5, 9, 16), (0, 17, 1000)):
        # With a change counter, a clearing just before we read that goes unnoticed for long.
        t = Cleared(SharedSlot(), tokens=False)
        c = Connection(t, active=True, rewrite_pause=pause,
                       **{**FAST, "rtx_base": 5.0, "rtx_cap": 5.0})
        c.start()
        wait_for(lambda least=least: t.writes >= least)
        time.sleep(0.5)
        c._stop.set()
        assert t.writes <= most, (pause, t.writes)
    raises(ValueError, Connection, t, active=True, rewrite_pause=-1)


def test_failed_read_is_retried_at_once():
    """The change must not count as seen before it was actually read."""
    class FailOnce(Slot):
        fail = False

        def read(self, n=None):
            if self.fail:
                self.fail = False
                return None
            return super().read(n)

    s = SharedSlot()
    tb = FailOnce(s)
    ta = Slot(s)
    a, b = connect(ta, tb, rtx_base=2.0, rtx_cap=2.0)
    writes = ta.writes
    tb.fail = True
    a.send(b"x")
    assert b.recv(timeout=1) == b"x"
    assert not tb.fail and ta.writes == writes + 1
    a.abort(); b.abort()


def test_permanently_busy_clipboard_is_reported():
    for error in (TransportBusy, OSError):
        class Busy(Slot):
            def write(self, text, error=error):
                raise error("locked by another program")

        a = Connection(Busy(SharedSlot()), active=True, io_timeout=0.2, **FAST)
        e = raises(ConnectionError, a.connect, 5)
        assert "locked by another program" in str(e)


def test_hung_clipboard_does_not_block_api():
    class Hung(Slot):
        def read(self, n=None):
            time.sleep(1.5)
            return super().read(n)

    s = SharedSlot()
    s.write(b"x")
    a = Connection(Hung(s), active=True, **FAST)
    t0 = time.monotonic()
    raises(ConnectionTimeout, a.connect, 0.2)
    assert time.monotonic() - t0 < 0.8


# -- dead, restarted and failing peers -----------------------------------------------
def _kill(conn):
    conn._stop.set()
    conn._thread.join()


def test_dead_peer_detected():
    a, b = pair(idle_timeout=0.4)
    _kill(b)
    a.send(b"x" * 1000)
    raises(ConnectionError, a.close)       # not silently "delivered"
    a, b = pair(idle_timeout=0.4)
    _kill(a)
    e = raises(ConnectionError, b.recv)    # not a fake end of stream
    assert "no response" in str(e)
    a, b = pair(idle_timeout=0.4)
    _kill(b)
    raises(ConnectionError, a.send, bytes(10 * a._queue.capacity))


def test_idle_connection_stays_up():
    a, b = pair(idle_timeout=0.4)
    time.sleep(1.2)
    a.send(b"still here")
    assert b.recv(timeout=2) == b"still here"
    a.abort(); b.abort()


def test_idle_connection_does_not_touch_what_was_copied():
    for tokens in (True, False):
        for copied in (b"the user's text", b""):       # "": something that isn't text
            slot = SharedSlot()
            a, b = connect(Slot(slot, tokens=tokens), Slot(slot, tokens=tokens),
                           idle_timeout=0.4, keep_copy=600)
            a.send(b"x")
            assert b.recv(timeout=2) == b"x"
            copy(copied, slot)
            time.sleep(1.0)
            assert slot.read() == copied
            for src, dst in ((a, b), (b, a)):
                src.send(b"still here")
                assert dst.recv(timeout=2) == b"still here"
            copy(copied, slot)
            b._stop.set()                             # it dies without a word
            b._thread.join()
            time.sleep(0.6)
            assert slot.read() == copied
            a.send(b"anyone?")
            assert "no response" in str(raises(ConnectionError, a.recv, timeout=5))
            a.abort()


def test_what_was_copied_is_only_kept_for_so_long():
    slot = SharedSlot()
    a, b = connect(Slot(slot), Slot(slot), idle_timeout=0.4, keep_copy=1)
    copy(b"copied", slot)
    b._stop.set()
    b._thread.join()
    t0 = time.monotonic()
    assert "no response" in str(raises(ConnectionError, a.recv, timeout=5))
    assert time.monotonic() - t0 > 0.7
    a.abort()
    for wrong in (-1, float("nan")):
        raises(ValueError, Connection, Slot(slot), active=True, keep_copy=wrong)


def test_program_that_hangs_after_something_was_copied_from_it():
    """On Linux it has to answer each read. As long as it doesn't, there is nothing to keep."""
    class Hanging(Slot):
        hangs = False

        def read(self, n=None):
            text = self.slot.read()
            if self.hangs and text == b"copied":
                raise TransportBusy("no answer")
            return text

    for lasts in (0.05, 2):
        slot = SharedSlot()
        ends = [Hanging(slot, tokens=False) for _ in range(2)]
        a, b = connect(*ends, idle_timeout=2, io_timeout=1, keep_copy=600)
        copy(b"copied", slot)
        for t in ends:
            t.hangs = True
        time.sleep(lasts)
        for t in ends:
            t.hangs = False
        time.sleep(0.6)
        assert (slot.read() == b"copied") == (lasts < 1)   # a moment does no harm
        a.send(b"x")
        assert b.recv(timeout=2) == b"x"
        a.abort(); b.abort()


def test_large_copy_is_not_read_all_the_time():
    class Slow(Slot):
        def __init__(self, *args, **kw):
            super().__init__(*args, **kw)
            self.took = []

        def read(self, n=None):
            text = self.slot.read()
            if text == b"large":
                t0 = time.monotonic()
                time.sleep(0.02)
                self.took.append(time.monotonic() - t0)
            return text

    slot = SharedSlot()
    ta, tb = Slow(slot, tokens=False), Slow(slot, tokens=False)
    a, b = connect(ta, tb, keep_copy=600)
    copy(b"large", slot)
    before, t0 = len(ta.took), time.monotonic()
    wait_for(lambda: len(ta.took) >= before + 6)      # it does look again,
    reading = sum(ta.took[before:])
    assert reading < (time.monotonic() - t0) / 3      # but mostly waits, however slow it all is
    t0 = time.monotonic()
    b.send(b"x")
    assert a.recv(timeout=5) == b"x"
    assert time.monotonic() - t0 < 1.5
    a.abort(); b.abort()


def test_what_we_send_does_not_wait_for_the_next_look_at_a_large_copy():
    class Slow(Slot):
        looked_at = 0.0

        def read(self, n=None):
            text = self.slot.read()
            if text == b"large":
                time.sleep(0.1)
                self.looked_at = time.monotonic()
            return text

    slot = SharedSlot()
    ta = Slow(slot, tokens=False)
    a, b = connect(ta, Slot(slot), keep_copy=600)
    copy(b"large", slot)
    seen = ta.looked_at
    wait_for(lambda: ta.looked_at != seen)            # the next look is half a second away
    before, t0 = ta.writes, time.monotonic()
    a.send(b"x")
    wait_for(lambda: ta.writes > before)
    assert time.monotonic() - t0 < 0.4                # it has looked again, and written
    assert b.recv(timeout=2) == b"x"
    a.abort(); b.abort()


def test_adaptive_poll_is_not_the_default():
    slot = Slot(SharedSlot())
    a = Connection(slot, active=True, poll=0.02)
    a._protocol._busy_at = a._pause() - 1e6     # the last time was long ago
    a._protocol.state, a._protocol._owe_now = State.ESTABLISHED, False
    assert a._pause() == 0.02
    for wrong in (0, -1, 2.1, float("nan")):
        raises(ValueError, Connection, slot, active=True, max_poll=wrong)


def test_a_few_bytes_are_only_held_back_for_a_moment():
    a = Connection(Slot(SharedSlot()), active=True, poll=0.02)
    a._protocol.state, a._protocol._owe_now = State.ESTABLISHED, False
    a.send(b"x")
    assert a._wake.is_set()                     # it doesn't wait for the next look,
    since, held_back = a._send._waiting_since, a._send.held_back
    assert abs(held_back(since) - HOLD_BACK) < 1e-6  # but more may follow, for the same frame
    assert held_back(since + HOLD_BACK) == 0
    a._wake.clear()
    a.send(b"y")
    assert not a._wake.is_set()                 # no need to look again for each
    assert a._send._waiting_since == since
    for held, pause in ((0.004, 0.004), (0.0, 0.02), (1.0, 0.02)):
        a._send.held_back = lambda now, held=held: held
        assert a._pause() == pause


def test_adaptive_poll_leaves_time_to_show_that_we_are_there():
    slot = Slot(SharedSlot())
    for idle, longest in ((60, 2), (None, 2), (8, 1), (2, 0.25), (0.1, 0.02)):
        a = Connection(slot, active=False, poll=0.02, max_poll=2, idle_timeout=idle)
        a._protocol._busy_at = time.monotonic() - 1e6
        assert a._pause() == longest, idle


def test_idle_connection_with_a_clipboard_each():
    """What was copied may reach only one of them, e.g. if the link doesn't pass on images."""
    ta, tb = synced_pair(0.01)
    # With 0.4 s, it failed if a slow machine stood still for 0.3 s.
    a, b = connect(ta, tb, idle_timeout=1, keep_copy=600)
    ta.slot.write(b"")
    time.sleep(2.5)
    a.send(b"still here")
    assert b.recv(timeout=2) == b"still here"
    copy(b"copied", ta.slot, tb.slot)
    time.sleep(2)
    assert ta.slot.read() == tb.slot.read() == b"copied"
    a.abort(); b.abort()


def test_abort_reaches_peer_with_reason():
    # Small frames that aren't compressed: `b` tells only for `RST_LINGER`, and a slow machine
    # may need longer to pack 4 MB of zeros. Then that frame replaces what `b` has said.
    a, b = pair(compress=False, mtu=1000)
    threading.Timer(0.05, b.abort, ("disk\x1b full",)).start()
    e = raises(ConnectionError, lambda: [a.send(bytes(100_000)) for _ in range(10**6)])
    assert "disk? full" in str(e)


def test_abort_ends_a_connect_in_another_thread_even_if_the_clipboard_hangs():
    ended, go_on = threading.Event(), threading.Event()
    t = Slot(SharedSlot())
    a = Connection(t, active=True, **FAST)
    a.start()
    wait_for(lambda: t.writes)
    hanging = threading.Event()

    def hang(*_):
        hanging.set()
        go_on.wait(10)
    t.token = t.read = t.write = hang
    assert hanging.wait(5)

    def connects():
        raises(ConnectionError, a.connect)
        ended.set()

    threading.Thread(target=connects, daemon=True).start()
    threading.Thread(target=a.abort, args=("interrupted",), daemon=True).start()
    assert ended.wait(5)
    go_on.set()


def test_shutdown_ends_a_connect_in_another_thread():
    a = Connection(Slot(SharedSlot()), active=False, **FAST)
    a.shutdown()                # before it has started
    for hangs in (False, True):
        slot, go_on = Slot(SharedSlot()), threading.Event()
        b = Connection(slot, active=False, **FAST)
        b.start()
        if hangs:
            slot.token = lambda go_on=go_on: go_on.wait(20)
        threading.Timer(0.1, b.shutdown).start()
        assert "connection closed" in str(raises(ConnectionError, b.connect, 10))
        go_on.set()


def test_connect_tells_the_peer_before_it_fails():
    s = SharedSlot()
    a = Connection(Slot(s), active=True, expects="this", **FAST)
    b = Connection(Slot(s), active=False, service="that", **FAST)
    b.start()
    assert "that" in str(raises(ConnectionError, a.connect, 5))
    assert not a._thread.is_alive()
    assert "that" in str(raises(ConnectionError, b.recv, timeout=5))


def test_abort_reason_that_utf8_cannot_express():
    a, b = pair()
    a.abort("bad name: \udce9")
    e = raises(ConnectionError, b.recv, timeout=2)
    assert "reset by peer: bad name: ?" in str(e)


def test_exception_in_with_block_is_not_eof():
    a, b = pair()
    try:
        with a:
            a.send(b"half")
            wait_for(lambda: a.bytes_acked == 4)
            raise ValueError
    except ValueError:
        pass
    assert b.recv(timeout=2) == b"half"
    raises(ConnectionError, b.recv, timeout=2)


def test_with_blocks_close_cleanly():
    a, b = pair()

    def server():
        with b:
            b.send(b.recv_exact(5).upper())
            assert b.recv() == b""
    t = threading.Thread(target=server, daemon=True)
    t.start()
    with a:
        a.send(b"hello")
        assert a.recv_exact(5) == b"HELLO"
    t.join(5)
    assert not t.is_alive()
    assert a._protocol.error is None and b._protocol.error is None


def test_restarted_peer_detected():
    s = SharedSlot()
    a, b = connect(Slot(s), Slot(s), io_timeout=0.5)
    _kill(a)
    a2 = Connection(Slot(s), active=True, **FAST)
    a2.start()
    # It waits for io_timeout + REPLACED * the retransmit timeout: up to 5.3 s, or more if
    # round trips take longer than 0.15 s, as on a busy computer.
    e = raises(ConnectionError, b.recv, timeout=15)
    assert "restarted" in str(e), e
    a2.abort()


def test_second_sender_does_not_break_a_connection():
    s = SharedSlot()
    a, b = connect(Slot(s), Slot(s), mtu=1024)
    rival = Connection(Slot(s), active=True, **FAST)
    rival.start()
    data = rand_bytes(100_000)
    t = threading.Thread(target=lambda: (a.send(data), a.close()), daemon=True)
    t.start()
    assert b.recv_exact(len(data), timeout=15) == data
    time.sleep(1)                          # an idle connection must survive too
    assert b.recv(timeout=5) == b""
    t.join(5)
    assert not t.is_alive()
    rival.abort(); a.abort(); b.abort()


def test_last_ack_lost_still_closes():
    s = SharedSlot()

    class DropFinalAck(Slot):
        dropped = 0

        def write(self, text):
            f = Frame.unpack(text)
            if f.ack == 1 and not f.flags & F_FIN and self.dropped < 2:
                self.dropped += 1
                return
            super().write(text)

    ta = DropFinalAck(s)
    a, b = connect(ta, Slot(s), **LOSSY)
    a.send_eof()
    assert b.recv(timeout=2) == b""
    t = threading.Thread(target=a.shutdown, daemon=True)
    t.start()
    b.close(timeout=3)
    assert ta.dropped == 2
    b.shutdown(); t.join(5)
    assert not t.is_alive()


def test_peer_that_cannot_be_understood_is_explained():
    for theirs, ours, why in ((b"one", b"two", "decoded: different password?)"),
                              (b"one", None, "decoded: does it use a password?)"),
                              (None, b"two", "decoded: it uses no password)")):
        s = SharedSlot()
        a = Connection(Slot(s), active=True, password=theirs, **FAST)
        b = Connection(Slot(s), active=False, password=ours, **FAST)
        a.start(); b.start()
        wait_for(lambda b=b: b._link.undecodable)     # making a key can take long
        assert why in str(raises(ConnectionTimeout, b.connect, 0.01))
        a.abort(); b.abort()


def test_peer_with_another_version_is_explained():
    """With a password too, as the tag isn't encrypted."""
    for password in (None, b"one"):
        s = SharedSlot()
        s.write(b"CS2:B:AAAA")
        b = Connection(Slot(s), active=False, password=password, **FAST)
        why = str(raises(ConnectionTimeout, b.connect, 0.3))
        assert "version 2 of the protocol, and this side 1: use the same version" in why, why
        b.abort()


# -- API contract ----------------------------------------------------------------------
def test_timeouts_are_not_eof():
    a, b = pair()
    raises(ConnectionTimeout, b.recv, timeout=0.05)
    raises(TimeoutError, b.recv, timeout=0)
    a.send(b"abc")
    raises(ConnectionTimeout, b.recv_exact, 5, timeout=0.3)
    a.send(b"de")
    assert b.recv_exact(5, timeout=2) == b"abcde"  # nothing was lost
    _kill(b)
    a.send(b"x")
    raises(ConnectionTimeout, a.close, timeout=0.1)
    raises(ConnectionError, a.send, b"after close")
    a.abort()


def test_negative_size_is_not_the_end():
    a, b = pair()
    a.send(b"abc")
    for n in (-1, -100):
        raises(ValueError, b.recv, n)
        raises(ValueError, b.recv_exact, n)
    assert b.recv(0) == b"" and b.recv_exact(3, timeout=5) == b"abc"
    a.abort(); b.abort()


def test_no_more_than_asked_for():
    """The rest is for the next call."""
    a, b = pair()
    a.send(b"abcdefgh")
    wait_for(lambda: a.bytes_acked == 8)
    assert [b.recv(1), b.recv_exact(1), b.recv(2), b.recv_exact(3)] == [b"a", b"b", b"cd", b"efg"]
    assert b.recv() == b"h"
    threading.Timer(0.2, a.send, (b"ijkl",)).start()
    b._recv.put_back(b"h")              # it gets a part, and later more than the rest
    assert b.recv_exact(3, timeout=5) == b"hij"
    assert b.recv_exact(2, timeout=5) == b"kl"
    wait_for(lambda: a.bytes_acked == 12)
    a.abort(); b.abort()


def test_peer_hears_of_a_shutdown_without_an_end():
    """At once, and never as if the stream had ended."""
    a, b = pair(idle_timeout=60)
    a.send(b"part")
    assert b.recv(timeout=5) == b"part"
    a.shutdown()
    assert "peer shut down" in str(raises(ConnectionError, b.recv, timeout=5))
    b.abort()


def test_shutdown_does_not_wait_for_ever_for_the_peers_end():
    a, b = pair(idle_timeout=60)
    a.send_eof()
    assert b.recv(timeout=5) == b""
    leaving = threading.Thread(target=a.shutdown, args=(0.2,), daemon=True)
    leaving.start()
    leaving.join(10)
    assert not leaving.is_alive()
    b.abort()


def test_send_that_times_out_says_how_much_it_took():
    a, b = pair(mtu=1024, recv_buffer=1000)
    data = rand_bytes(500_000)
    sent = raises(ConnectionTimeout, a.send, data, timeout=0.3).sent
    assert 0 < sent < len(data)
    threading.Thread(target=lambda: (a.send(data[sent:]), a.send_eof()), daemon=True).start()
    got = bytearray()
    while chunk := b.recv(timeout=10):
        got += chunk
    assert got == data


def test_wrong_service_is_explained_and_the_listener_goes_on():
    slot = SharedSlot()
    b = Connection(Slot(slot), active=False, service="recv", expects="send", **FAST)
    a = Connection(Slot(slot), active=True, service="pipe", expects="pipe", **FAST)
    b.start()
    assert "'send'" in str(raises(ConnectionError, a.connect, 5))
    assert "'pipe'" in str(raises(ConnectionTimeout, b.connect, 0.1))
    a = Connection(Slot(slot), active=True, service="send", expects="recv", **FAST)
    a.connect(5)
    b.connect(5)
    a.send(b"x")
    assert b.recv(timeout=5) == b"x"
    a.abort(); b.abort()
    raises(ValueError, Connection, Slot(slot), active=True, service="x" * 65)


def test_close_before_connect():
    a = Connection(Slot(SharedSlot()), active=True, **FAST)
    raises(ConnectionError, a.close)


def test_parameter_validation():
    for bad in (dict(mtu=0), dict(mtu=-5), dict(mtu=1 << 40), dict(poll=0), dict(max_mtu=0),
                dict(max_mtu=-5), dict(max_mtu=1 << 40), dict(mtu=2000, max_mtu=1999)):
        raises(ValueError, Connection, Slot(SharedSlot()), True, **bad)
    for fine in (dict(mtu=MIN_MTU), dict(mtu=MAX_MTU), dict(max_mtu=MAX_MTU)):
        Connection(Slot(SharedSlot()), True, **fine)


def test_room_for_what_is_to_be_sent():
    """Two frames: one on its way, and the next. More takes longer to copy."""
    def room(**given):
        return Connection(Slot(SharedSlot()), True, **given)._queue.capacity / (1 << 20)

    assert 8 <= room() < 9 and 8 <= room(mtu=4 << 20) < 9     # the first may grow to that
    assert room(mtu=16 << 20) == 32
    assert room(mtu=4 << 20, max_outstanding=5) == 20


def test_compression_is_an_option():
    for compress in (True, False):
        s = SharedSlot()
        ta = Limited(s, 1 << 30)
        one_way(ta, Slot(s), bytes(50_000), compress=compress)
        assert (max(ta.sizes) < 5000) == compress


def test_receive_buffer_is_bounded():
    data = rand_bytes(400_000)
    s = SharedSlot()

    class DropWindowUpdate(Slot):  # recovering from that takes a probe
        armed = False

        def write(self, text):
            if self.armed:
                self.armed = False
                return
            super().write(text)

    tb = DropWindowUpdate(s)
    a, b = connect(Slot(s), tb, mtu=2048, recv_buffer=20_000)
    t = threading.Thread(target=lambda: (a.send(data), a.close()), daemon=True)
    t.start()
    wait_for(lambda: len(b._recv.unread) >= 20_000)
    time.sleep(0.2)
    assert len(b._recv.unread) <= 20_000 + 2 * 2048, len(b._recv.unread)
    tb.armed = True
    assert b.recv_exact(len(data), timeout=20) == data
    assert not tb.armed
    t.join(5)
    assert not t.is_alive()
    a.abort(); b.abort()


# -- size of the frames --------------------------------------------------------------------
class Limited(Slot):
    """A link that drops what is longer than ``limit``, and says nothing."""

    def __init__(self, slot, limit, **kw):
        super().__init__(slot, **kw)
        self.limit, self.sizes = limit, []

    def write(self, text):
        self.sizes.append(len(text))
        if len(text) <= self.limit:
            super().write(text)


def test_link_with_a_limit():
    """Nobody has to know it. Much smaller ones than that of Windows' Cloud Clipboard, which
    takes some 100 KB, aren't worth it."""
    for tokens in (True, False):
        s = SharedSlot()
        ta = Limited(s, 75_000, tokens=tokens)
        _, _, took = one_way(ta, Limited(s, 75_000, tokens=tokens), rand_bytes(1_000_000))
        assert max(ta.sizes) > 256 * 1024 and took < 5, took
        # The first size, and the next one that fails. Each once more, to be sure
        assert len([n for n in ta.sizes if n > 75_000]) == 4, ta.sizes


def test_long_transfer_finds_the_largest_frame():
    """... that the link takes and that is faster than smaller ones."""
    s, data = SharedSlot(), rand_bytes(8 << 20)
    ta = Limited(s, 1 << 20, op=0.02)
    a, b = connect(ta, Limited(s, 1 << 20, op=0.02), compress=False)
    a._send.size.try_after = 0.1
    threading.Thread(target=lambda: (a.send(data), a.send_eof()), daemon=True).start()
    assert b.recv_exact(len(data) + 1, timeout=20) == data
    a.abort(); b.abort()
    at_most = [n for n in ta.sizes if n <= 1 << 20]
    assert len(ta.sizes) - len(at_most) == 1          # one attempt that failed
    assert sorted(at_most)[-4] > 500 * 1024, ta.sizes


def test_text_that_hangs_all_who_read_it():
    """As over RDP, if it is too large for the link. Each time it is written costs one such read,
    not two."""
    class Hangs(Slot):
        hung = 0

        def read(self, n=None):
            held = super().read(n)
            if held and len(held) > 75_000:
                self.hung += 1
                time.sleep(1.1)
                raise TransportBusy("did not respond")
            return held

    s = SharedSlot()
    ta = Hangs(s, tokens=False)
    _, _, took = one_way(ta, Hangs(s, tokens=False), rand_bytes(300_000))
    assert ta.hung == 4 and took < 7, (ta.hung, took)     # two sizes, twice each


def test_both_leave_more_time_after_a_hung_read():
    class Hangs(Slot):
        now = False

        def read(self, n=None):
            if self.now:
                self.now = False
                time.sleep(1.1)
                raise TransportBusy("did not respond")
            return super().read(n)

    s = SharedSlot()
    tb = Hangs(s, 0.01, tokens=False)
    a, b = connect(Slot(s, 0.01, tokens=False), tb)
    pauses = [lambda c=c: c._protocol._spacing.pause for c in (a, b)]
    assert [p() for p in pauses] == [a.poll, b.poll]
    a.send(b"x")                                     # so that both know the round trip
    assert b.recv(timeout=5) == b"x"
    b.send(b"y")
    assert a.recv(timeout=5) == b"y"
    wait_for(lambda: a._protocol.timer.trip and b._protocol.timer.trip)
    tb.now = True
    wait_for(lambda: not tb.now)                     # until it hangs
    a.send(b"x")
    assert b.recv(timeout=5) == b"x"
    b.send(b"y")
    assert a.recv(timeout=5) == b"y"
    assert all(p() > 5 * a.poll for p in pauses), [p() for p in pauses]
    a.abort(); b.abort()


def test_size_that_was_given():
    for mtu in (70, 200, 700):
        s = SharedSlot()
        ta = Limited(s, 1 << 30)
        one_way(ta, Slot(s), rand_bytes(2_000_000), mtu=mtu * 1024)
        assert 0.99 * mtu * 1024 < max(ta.sizes) < mtu * 1024 + 200, mtu


def test_sizes_to_start_with_and_to_grow_to():
    def sizes(**given):
        """-> those of (the first frame, the largest), in KiB"""
        conn = Connection(Slot(SharedSlot()), True, **given)
        size = conn._send.size
        first = size.now
        for _ in range(60):
            size.try_after = 0
            size.arrived(size.now, 1e-3)
        return first / KIB, size.now / KIB

    KIB = 1024
    assert sizes() == (256, 4096)
    assert sizes(mtu=512 * KIB) == (512, 512)
    assert sizes(mtu=256 * KIB) == (256, 256)
    assert sizes(max_mtu=256 * KIB) == (256, 256)
    assert sizes(max_mtu=100 * KIB) == (100, 100)
    assert sizes(max_mtu=1024 * KIB) == (256, 1024)
    assert sizes(mtu=512 * KIB, max_mtu=2048 * KIB) == (512, 2048)
    assert sizes(mtu=1 * KIB, max_mtu=4096 * KIB) == (1, 1024)    # or too many segments


# -- segment packing -----------------------------------------------------------------------
def test_compression_is_not_tried_for_each_segment():
    """That would be slow for data that can't be compressed. But it must not miss what can."""
    def packed(*parts):
        """-> for each segment, whether it was compressed"""
        packer, source, found = SegmentPacker(1000), SendQueue(threading.RLock(), 1 << 20), []
        for part in parts:
            source.add(memoryview(part))
            while source.waiting:
                found.append(packer.pack(source, 4000)[2])
        return found

    def missed(n):
        """-> how many segments weren't compressed, after ``n`` that couldn't be"""
        return packed(rand_bytes(n * 1000), bytes(40_000)).index(True) - n

    assert missed(1) == 0 and all(missed(n) < n for n in range(1, 30))
    assert max(missed(n) for n in range(4, 9)) == 3   # less and less often, but once per frame
    assert max(missed(n) for n in range(10, 30)) == 3
    assert packed(rand_bytes(100), bytes(20_000)) == [False, True]    # a short one says little
    found = packed(rand_bytes(20_000), bytes(80_000), rand_bytes(1000), bytes(40_000))
    assert found[-4:].count(False) == 1               # it has started over


def test_small_request_does_not_stop_compression():
    """It goes first, and what is behind it may only come while we try to compress it."""
    class Late:
        waiting = 10

        def __init__(self):
            self.pieces = [b"0123456789"]

        def take(self, n):
            return self.pieces.pop() if self.pieces else bytes(n)

    packer, source = SegmentPacker(1000), Late()
    assert [packer.pack(source, 4000)[2] for _ in range(3)] == [False, True, True]


def test_segments_fill_but_never_exceed_mtu():
    import zlib
    text = b"".join(b"line %d of some fairly repetitive log\n" % i
                    for i in range(150_000))
    mixed = b"".join(rand_bytes(3000, i) + bytes(9000) for i in range(200))
    for mtu in (128, 700, 4096, 100 * 1024, 256 * 1024):
        packer = SegmentPacker(mtu)
        for name, src in dict(text=text, mixed=mixed, zeros=bytes(5 << 20),
                              rand=rand_bytes(600_000), tiny=b"hello").items():
            source = SendQueue(threading.RLock(), len(src))
            source.add(memoryview(src))
            used, payload, packed = packer.pack(source)
            assert source.take(len(src)) == src[used:]  # the rest stays there
            assert 0 < len(payload) <= mtu, (name, mtu, len(payload))
            back = zlib.decompress(payload) if packed else payload
            assert back == src[:used], (name, mtu)
            most = min(packer.raw_max, len(src))        # or the peer wouldn't take it
            assert used <= most, (name, mtu, used)
            if name == "zeros" and mtu >= 4096:
                assert used == most, (mtu, used)
            if name == "text" and mtu >= 4096:
                assert len(payload) > 0.8 * mtu or used == most, (mtu, len(payload))
            if name == "rand":
                assert used == min(mtu, len(src)) and not packed


def test_source_that_trickles_does_not_hold_up_a_frame():
    """It gets more while we take from it, for as long as we do."""
    class Trickle:
        waiting = 50
        taken = 0

        def take(self, n):
            self.taken += 1
            return b"x" * 50

    for compress in (True, False):
        source = Trickle()
        used, _, _ = SegmentPacker(256 * 1024, compress).pack(source)
        assert used == 50 * source.taken and source.taken <= 2


def test_large_frames_are_compressed_too():
    data = b"some text that repeats itself\n" * 100_000
    source = SendQueue(threading.RLock(), len(data))
    source.add(memoryview(data))
    used, payload, packed = SegmentPacker(4 << 20).pack(source)
    assert used == len(data) and packed and len(payload) < len(data) // 10


def test_small_writes_are_coalesced():
    a, b = pair(mtu=64 * 1024, poll=0.02)
    base = a._send.next_seq
    for _ in range(20):
        a.send(rand_bytes(1000))
    b.recv_exact(20_000, timeout=3)
    assert a._send.next_seq - base <= 2, a._send.next_seq - base
    a.abort(); b.abort()


def test_answer_shares_a_frame_with_the_ack():
    s = SharedSlot()
    ta, tb = Slot(s, 0.02), Slot(s, 0.02)
    a, b = connect(ta, tb, rtx_base=1.0, rtx_cap=1.0, poll=0.03)

    def answer():
        while data := b.recv():
            for part in (data[:1], data[1:]):    # in pieces, as programs do
                b.send(part)
        b.close()
    t = threading.Thread(target=answer, daemon=True)
    t.start()
    a.send(b"hello")
    assert a.recv_exact(5, timeout=5) == b"hello"
    before = ta.writes + tb.writes
    for _ in range(10):
        a.send(b"hello")
        assert a.recv_exact(5, timeout=5) == b"hello"
    # Two each: the request and the answer, both with an ACK. Some may be unlucky.
    assert ta.writes + tb.writes - before < 28, ta.writes + tb.writes - before
    a.close()
    t.join(5)
    assert not t.is_alive()
    a.shutdown(); b.shutdown()


def test_first_data_shares_a_frame_with_the_handshake():
    for _ in range(3):     # the scheduler may be late once
        s = SharedSlot()
        ta, opts = Slot(s, 0.02), {**FAST, "rtx_base": 1.0, "rtx_cap": 1.0}
        a = Connection(ta, active=True, **opts)
        b = Connection(Slot(s, 0.02), active=False, **opts)
        b.start()
        a.connect(timeout=10)
        a.send(b"hello")
        assert b.recv_exact(5, timeout=5) == b"hello"
        writes = ta.writes
        a.shutdown(); b.shutdown()
        if writes == 2:    # SYN, and the ACK with the data
            return
    raise AssertionError(f"{writes} writes")


def test_corrupt_segment_fails_both_sides():
    a, b = pair()
    a._packer.pack = lambda source, frame: (len(source.take(9)), b"not zlib", True)
    a.send(b"x")
    assert "invalid segment" in str(raises(ConnectionError, b.recv, timeout=2))
    raises(ConnectionError, a.close)


if __name__ == "__main__":
    main(globals(), workers=4)
