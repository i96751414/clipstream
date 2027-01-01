import contextlib
import io
import logging
import os
import random
import sys
import threading
import time
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from _util import FAST, Slot, connect, pair, raises, rand_bytes, wait_for

from clipstream import pacing, protocol, sizing, transport
from clipstream.frame import F_RST, Frame
from clipstream.protocol import State
from clipstream.stream import Connection, ConnectionError
from clipstream.transport import InMemoryTransport, SharedSlot, Transport, TransportError


def _run_pair(password=None, noise=False, size_a=40_000, size_b=25_000,
              mtu=1024, seed=1):
    rng = random.Random(seed)
    data_a = bytes(rng.getrandbits(8) for _ in range(size_a))
    data_b = bytes(rng.getrandbits(8) for _ in range(size_b))

    slot = SharedSlot()
    a = Connection(InMemoryTransport(slot), active=True, password=password,
                   mtu=mtu, poll=0.0005, rtx_base=0.02, rtx_cap=0.5)
    b = Connection(InMemoryTransport(slot), active=False, password=password,
                   mtu=mtu, poll=0.0005, rtx_base=0.02, rtx_cap=0.5)

    got_a = bytearray()
    got_b = bytearray()
    stop_noise = threading.Event()

    def noise_fn():
        while not stop_noise.is_set():
            time.sleep(rng.uniform(0.01, 0.04))
            if rng.random() < 0.5:
                slot.write(b"garbage-%f" % rng.random())

    def sender(conn, data):
        conn.send(data)
        conn.close(timeout=60)

    def receiver(conn, sink):
        while True:
            chunk = conn.recv(timeout=60)
            if not chunk:
                break
            sink += chunk

    a.start(); b.start()
    a.connect(timeout=30); b.connect(timeout=30)

    threads = [
        threading.Thread(target=sender, args=(a, data_a)),
        threading.Thread(target=sender, args=(b, data_b)),
        threading.Thread(target=receiver, args=(a, got_a)),  # a receives b's data
        threading.Thread(target=receiver, args=(b, got_b)),  # b receives a's data
    ]
    nt = threading.Thread(target=noise_fn) if noise else None
    if nt:
        nt.start()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=90)
    stop_noise.set()
    if nt:
        nt.join(timeout=5)
    a.shutdown()
    b.shutdown()

    assert bytes(got_b) == data_a, f"a->b mismatch: {len(got_b)}/{len(data_a)}"
    assert bytes(got_a) == data_b, f"b->a mismatch: {len(got_a)}/{len(data_b)}"


def test_clean_fullduplex():
    _run_pair(noise=False)


def test_with_noise():
    _run_pair(noise=True, size_a=12_000, size_b=9_000, mtu=512, seed=7)


def test_encrypted():
    _run_pair(password=b"hunter2", noise=True, size_a=10_000, size_b=8_000,
              mtu=700, seed=3)


@contextlib.contextmanager
def _logged():
    """-> a list of what gets logged meanwhile"""
    log, seen = logging.getLogger("clipstream"), []
    handler = logging.Handler(logging.DEBUG)
    handler.emit = lambda record: seen.append(record.getMessage())
    log.addHandler(handler)
    before = log.level
    log.setLevel(logging.DEBUG)
    try:
        yield seen
    finally:
        log.removeHandler(handler)
        log.setLevel(before)


def test_frames_are_logged_and_nothing_is_printed():
    out = io.StringIO()
    with _logged() as seen, contextlib.redirect_stderr(out), contextlib.redirect_stdout(out):
        _run_pair(size_a=1000, size_b=1000)
    assert {" ".join(s.split()[:2]) for s in seen} >= {
        "active READ", "active WROTE", "passive READ", "passive WROTE"}, seen
    assert out.getvalue() == ""


def test_new_size_of_the_frames_is_logged():
    s = SharedSlot()
    # Nothing gets lost. So no frame may be repeated, or its time doesn't count.
    a, b = connect(Slot(s), Slot(s), compress=False, max_mtu=512 * 1024, rtx_base=2.0, rtx_cap=8.0)
    a._send.size.try_after = 0
    # Whether it is faster is up to chance, as all of them take next to no time
    with _logged() as seen, mock.patch.object(sizing, "GAIN", 0):
        a.send(data := rand_bytes(2_000_000))
        assert b.recv_exact(len(data), timeout=10) == data
    a.abort(); b.abort()
    assert [s for s in seen if "size" in s] == \
        ["active frame size is now 512 KiB: trying a larger size"]


class Late:
    """A `LateSource` that does as it is told."""

    def __init__(self, wait=0.0):
        self.wait, self.data, self.hurry, self.asked = wait, b"", False, 0

    @property
    def waiting(self):
        return len(self.data)

    def take(self, n):
        out, self.data = self.data[:n], self.data[n:]
        return out

    def reply_wait(self, now):
        assert abs(now - time.monotonic()) < 5
        self.asked += 1
        return self.wait

    def hurried(self, now):
        return self.hurry


def _came_with_the_ack(source, app):
    """``app`` is given the other end of a connection, which sends what ``source`` has, and
    then asks for more -> what a request got along with its ACK, and after how many seconds"""
    s = SharedSlot()
    a, b = connect(Slot(s), Slot(s))
    b.send_from(source)

    def run():
        with contextlib.suppress(ConnectionError):   # once it is over
            while b.recv():
                app(b)
    threading.Thread(target=run, daemon=True).start()
    got = {}
    real = a._protocol.on_frame

    def on_frame(f, data, now):
        real(f, data, now)
        if a.bytes_acked and not got:
            got[bytes(a._recv.unread)] = now - start
    a._protocol.on_frame = on_frame
    # As if a round trip took long, or it wouldn't be worth it
    with (mock.patch.object(pacing, "REPLY_WAIT", 1.0),
          mock.patch.object(protocol, "worthwhile", lambda wait, srtt: wait)):
        start = time.monotonic()
        a.send(b"?")
        wait_for(lambda: got)
    a.abort(); b.abort()
    return next(iter(got.items()))


def test_ack_waits_until_a_late_source_has_seen_everything():
    def answer(b):
        time.sleep(0.1)
        source.data += b"yes"
        b.data_waiting()
    source = Late()
    got, took = _came_with_the_ack(source, answer)
    assert got == b"yes" and took < 0.7              # not for as long as possible
    assert source.asked

    got, took = _came_with_the_ack(Late(), lambda b: time.sleep(5))
    assert got == b"" and 0.9 < took < 3             # but not for ever, if it doesn't ask for more


def test_ack_waits_for_an_answer_as_long_as_a_late_source_says():
    def answer(b):
        def later():
            time.sleep(0.1)
            source.data += b"yes"
            b.data_waiting()
        threading.Thread(target=later, daemon=True).start()
    source = Late(wait=0.4)
    got, took = _came_with_the_ack(source, answer)
    assert got == b"yes" and 0.35 < took < 0.9
    assert _came_with_the_ack(source := Late(), answer)[0] == b""
    got, took = _came_with_the_ack(source := Late(wait=30), answer)
    assert got == b"yes" and 0.9 < took < 3          # not longer than for others


def test_ack_goes_soon_after_the_answer():
    """Not after all of the time that it may wait for one."""
    for late in (False, True):
        a = Connection(Slot(SharedSlot()), active=True)
        if late:
            a.send_from(source := Late(wait=30))
            a._recv.awaited = True
        with (mock.patch.object(a._protocol, "reply_wait", lambda now: 30),
              mock.patch.object(a._protocol, "answer_wait", lambda now: source.wait)):
            if not late:
                source = Late(wait=30)
            engine = threading.Thread(target=a._await_reply)
            engine.start()
            wait_for(lambda: a._answering)
            a.data_waiting()                         # a part of it: ask again
            engine.join(0.1)
            assert engine.is_alive()
            source.wait = 0.0
            a.data_waiting()
            engine.join(5)
            assert not engine.is_alive() and not a._answering and not a._wake.is_set()


def test_data_goes_as_soon_as_the_last_frame_has_had_its_time():
    a = Connection(Slot(SharedSlot(), tokens=False), active=True, poll=0.5, idle_timeout=None)
    a._protocol.state = State.ESTABLISHED
    a._step()                                        # writes the ACK of the handshake
    a._protocol._tx, a._protocol.timer.wrote_at = 1, time.monotonic()
    a._protocol._spacing.pause = 0.2
    a._send._max_delay = 0.0
    assert a._pause() == 0.5
    a.send(b"x")
    a._step()
    assert not a._send.flight and 0 < a._pause() <= 0.2
    a._protocol._echo = 1                            # read
    a._step()
    assert a._send.flight and a._pause() == 0.5


def test_no_need_to_look_again_just_before_sending():
    """Without a change counter, each look reads all there is."""
    class Counting(Slot):
        reads = 0

        def read(self, n=None):
            self.reads += 1
            return super().read(n)

    for tokens, before, reads in ((False, 0, 0), (True, 0, 1), (False, 100, 1)):
        slot = Counting(SharedSlot(), tokens=tokens)
        slot.write(b"copied by someone")
        a = Connection(slot, active=True, poll=50, idle_timeout=None)
        a._protocol.state = State.ESTABLISHED
        a._protocol._spacing.pause = 0.0             # the peer has read what we wrote
        a._step()
        slot.write(b"and something else")
        a._link.took = 50                            # seconds, that a look takes
        a._link._used_at -= before
        looked = slot.reads
        a.send(b"x")
        a._send._waiting_since -= 1                  # long enough for more to follow
        a._step()
        assert slot.reads - looked == reads and a._send.flight, (tokens, before)
        a._link._used_at = time.monotonic()
        a.send(b"y")                                 # can't go yet, so look for the answer
        a._step()
        assert slot.reads - looked > reads or tokens


def test_answer_goes_without_another_look_if_that_takes_longer_than_the_pause():
    """With the time between two frames over, the last look is older than ``poll``."""
    for took, looks in ((50, False), (0.01, True)):  # a short one may be of use
        slot = Slot(SharedSlot(), tokens=False)
        slot.write(b"copied by someone")
        a = Connection(slot, active=True, poll=0.02, idle_timeout=None)
        a._protocol.state = State.ESTABLISHED
        a._step()
        a.send(b"x")
        a._send._waiting_since -= 1
        a._protocol.timer.wrote_at -= 1              # so the pause after the last frame is over
        a._link.took, a._link._used_at = took, time.monotonic() - 0.03
        seen = []
        receive = a._receive
        a._receive = lambda force=False: (seen.append(force), receive(force))
        a._step()
        assert a._send.flight and bool(seen) == looks, took


def test_passive_side_does_not_look_again_at_once_after_a_hung_read():
    """Only the same text can be there, and reading it would hang again."""
    b = Connection(Slot(SharedSlot()), active=False)
    b._protocol.state = State.ESTABLISHED
    looks = []
    b._receive = lambda force=False: looks.append(force)
    b._protocol.read_hung(time.monotonic() + 60)
    b._step()
    assert not looks
    b._protocol.read_hung(time.monotonic() - 1)
    b._protocol.read_hung(time.monotonic() - 1)
    b._step()
    assert looks


def test_a_few_bytes_do_not_wait_for_the_next_look():
    # Repeated sooner than they look, their frames would replace each other unseen.
    a, b = pair(poll=0.5, rtx_base=2.0, rtx_cap=8.0)
    time.sleep(0.1)                                  # until it has looked
    start = time.monotonic()
    a.send(b"x")
    wait_for(lambda: a._send.flight)
    assert time.monotonic() - start < 0.3
    a.abort(); b.abort()


def test_answer_that_goes_with_the_ack_needs_no_other_look():
    a = Connection(Slot(SharedSlot()), active=True)
    a._await_reply = a._wake.set                     # as if the app had answered meanwhile
    a._step()
    assert not a._wake.is_set()


def test_frames_are_small_again_if_a_late_source_is_in_a_hurry():
    s = SharedSlot()
    a, b = connect(Slot(s), Slot(s))
    a.send_from(source := Late())
    first = a._send.size.now
    a._send.size.now = a._send.size._good = 2 * first
    source.data = b"x"
    a.data_waiting()
    assert b.recv(timeout=5) == b"x" and a._send.size.now == 2 * first
    source.hurry = True
    time.sleep(0.1)
    assert a._send.size.now == 2 * first             # not before the next frame
    source.data = b"y"
    a.data_waiting()
    wait_for(lambda: a._send.size.now == first)
    assert b.recv(timeout=5) == b"y" and a._send.hurried
    a.abort(); b.abort()


def test_with_block():
    class Closing(Transport):
        def close(self):
            closed.append(True)
            if fails:
                raise TransportError("it didn't stay")
    for fails in (False, True):
        closed = []
        with contextlib.suppress(TransportError), Closing() as b:
            assert isinstance(b, Closing) and not closed
        assert closed == [True]

        def program():
            with Closing():
                raise ValueError("what went wrong first")
        with mock.patch.object(transport.log, "warning") as warning:
            raises(ValueError, program)
        assert len(closed) == 2
        said = [call.args[0] % call.args[1:] for call in warning.call_args_list]
        assert said == (["warning: it didn't stay"] if fails else [])
    with Transport():              # most have nothing to do for it
        pass

    def fine():
        with Closing():
            pass
    assert "didn't stay" in str(raises(TransportError, fine))


def _reads(seconds, *transports):
    """-> how often each is read in that time"""
    counts, real = [0] * len(transports), [t.read for t in transports]

    def counted(i):
        def read(n):
            counts[i] += 1
            return real[i](n)
        return read
    for i, t in enumerate(transports):
        t.read = counted(i)
    time.sleep(seconds)
    for t, read in zip(transports, real, strict=True):
        t.read = read
    return counts


def test_adaptive_poll():
    """Looks less often when nothing happens, which must not slow down anything else."""
    slot = SharedSlot()
    ta, tb = Slot(slot, tokens=False), Slot(slot, tokens=False)
    opts = {**FAST, "poll": 0.01}
    a = Connection(ta, active=True, **opts)
    b = Connection(tb, active=False, max_poll=1, **opts)        # only one side does it
    data = rand_bytes(1_000_000)

    def exchange():
        a.send(data)
        assert b.recv_exact(len(data), 20) == data
        t0 = time.monotonic()
        for _ in range(20):
            a.send(b"q")
            assert b.recv(timeout=5) == b"q"
            b.send(b"r")
            assert a.recv(timeout=5) == b"r"
        took = time.monotonic() - t0
        assert took < 4, took                   # with a pause each time, about 10

    def is_calm():
        time.sleep(1.5)
        often, seldom = _reads(1.5, ta, tb)     # at once, as the machine may be slow
        assert 1 <= seldom < often / 5, (often, seldom)

    # Sooner than usual
    with mock.patch.multiple(pacing, CALM=0.3, CALM_SHARE=1):
        b.start()
        time.sleep(1.5)
        assert _reads(1.5, tb)[0] < 5           # also while it waits for someone to connect
        a.connect(5); b.connect(5)
        exchange()
        is_calm()
        seen, writes = threading.Event(), tb.writes
        real = tb.read
        tb.read = lambda n: (seen.set(), real(n))[1]
        assert seen.wait(5)                     # the next look is a second away,
        t0 = time.monotonic()
        b.send(b"at once")
        wait_for(lambda: tb.writes > writes)
        took = time.monotonic() - t0
        assert took < 0.5, took                 # but what we send doesn't wait for that
        tb.read = real
        assert a.recv(timeout=5) == b"at once"
        is_calm()
        a.send(b"?")
        assert b.recv(timeout=5) == b"?"        # this one may be noticed late, but no more
        exchange()
        a.close(); b.close(); a.shutdown(); b.shutdown()


def test_abort_or_shutdown_just_as_the_thread_starts():
    """The peer must hear of it all the same, not wait for an answer to our SYN."""
    real = threading.Thread.start
    for active, end in ((True, Connection.abort), (False, Connection.shutdown)):
        s, starting = SharedSlot(), threading.Event()
        a = Connection(Slot(s), active=active, **FAST)

        def start_slowly(thread, starting=starting):
            real(thread)
            if thread.name == "clipstream":
                starting.set()
                time.sleep(0.2)
        with mock.patch.object(threading.Thread, "start", start_slowly):
            t = threading.Thread(target=a.start)
            t.start()
            assert starting.wait(5)
            end(a)
            t.join()
        assert not a._thread.is_alive()
        if active:
            assert Frame.unpack(s.read()).flags & F_RST


def test_connect_in_two_threads_at_once():
    """There must only be one engine, or both would work on the same data."""
    s, real, started = SharedSlot(), threading.Thread.start, []

    def start_slowly(thread):
        real(thread)
        if thread.name == "clipstream":
            started.append(thread)
            time.sleep(0.1)
    a, b = (Connection(Slot(s), active=active, **FAST) for active in (True, False))
    with mock.patch.object(threading.Thread, "start", start_slowly):
        threads = [threading.Thread(target=c.connect, args=(10,)) for c in (a, a, b, b)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    assert len(started) == 2
    a.abort(); b.abort()


def test_abort_after_the_thread_could_not_be_started():
    a = Connection(Slot(SharedSlot()), active=True, **FAST)
    with mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("too many")):
        assert "too many" in str(raises(RuntimeError, a.connect))
    a.abort()


def test_link_that_drops_large_texts_is_explained():
    class Limited(Slot):
        def write(self, text):
            if len(text) < 20_000:
                super().write(text)

    slot = SharedSlot()
    with mock.patch.object(protocol, "TOO_LARGE", 0.5):
        a, b = connect(Limited(slot), Limited(slot), mtu=64 * 1024, idle_timeout=2.0)
        a.send(b"small enough")
        assert b.recv(timeout=5)
        a.send(rand_bytes(64 * 1024))
        assert "smaller mtu" in str(raises(ConnectionError, a.recv, timeout=10))


if __name__ == "__main__":
    from _util import main
    main(globals())
