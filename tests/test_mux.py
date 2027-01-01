"""`Mux`: many streams over one connection."""
import math
import struct
import threading
import time

from _util import Slot, connect, main, pair, raises, rand_bytes, synced_pair, wait_for

from clipstream import mux
from clipstream.mux import BY_SENDER, DATA, END, HEADER, HELLO, OPEN, WINDOW_UPDATE, Mux
from clipstream.pacing import REPLY_WAIT
from clipstream.segment import PER_FRAME, SEGMENT, SegmentPacker
from clipstream.stream import ConnectionError, ConnectionTimeout
from clipstream.transport import SharedSlot


def start(fn, *args):
    t = threading.Thread(target=fn, args=args, daemon=True)
    t.start()
    return t


def muxes(conns=None, **kw):
    a, b = conns or pair(**kw)
    return Mux(a), Mux(b)


def read_all(s):
    got = bytearray()  # not bytes: many large copies, which macOS is slow to free
    while data := s.recv(timeout=10):
        got += data
    return bytes(got)


def test_peer_learns_that_a_stream_is_open_though_nothing_follows():
    """The app neither answers what came with the request nor ends the stream."""
    a, b = muxes()
    first = a.open(b"x")
    b.accept(timeout=5).confirm()
    first.wait_opened(timeout=5)             # so b has nothing else to say that it could go with
    s = a.open(b"x")
    s.send(b"?")
    t = b.accept(timeout=5)
    wait_for(lambda: t._unread)
    t.confirm()
    start = time.monotonic()
    s.wait_opened(timeout=5)
    assert time.monotonic() - start > mux.CONFIRM / 2     # but first it waited for an answer
    a.close(); b.close()


def serve(m, handle):
    """Run ``handle`` in a thread for each stream the peer opens."""
    def loop():
        while s := m.accept():
            start(handle, s)
    return start(loop)


def echo(s):
    s.confirm()
    while data := s.recv():
        s.send(data)
    s.send_eof()


def opened(a, b, target=b"x"):
    """-> both ends of a new stream"""
    s = a.open(target)
    t = b.accept(timeout=5)
    assert t.target == target
    t.confirm()
    s.wait_opened(timeout=5)
    return s, t


def chunk(kind, number, payload=b"", length=None):
    return HEADER.pack(kind, number, len(payload) if length is None else length) + payload


# -- the normal case -----------------------------------------------------------
def check_many_streams(conns, count, size):
    a, b = muxes(conns)
    serve(a, echo)
    serve(b, echo)
    bad = []

    def client(m, i):
        data = rand_bytes(size + i, i)
        s = m.open(b"echo")
        sender = start(lambda: (s.send(data), s.send_eof()))
        if read_all(s) != data:
            bad.append(i)
        s.wait_ended()
        sender.join(5)

    threads = [start(client, m, i) for i in range(count) for m in (a, b)]
    for t in threads:
        t.join(30)
        assert not t.is_alive(), "stalled"
    assert not bad, bad
    wait_for(lambda: not a._streams and not b._streams)  # nothing kept
    assert a._extra == b._extra == 0


def test_many_streams_in_both_directions():
    check_many_streams(pair(), 40, 30_000)


def test_over_two_clipboards_without_a_change_counter():
    slot = SharedSlot()
    check_many_streams(connect(Slot(slot, tokens=False), Slot(slot, tokens=False)), 10, 50_000)
    check_many_streams(connect(*synced_pair(0.01)), 10, 50_000)


def test_large_stream_is_intact():
    a, b = muxes()
    s, t = opened(a, b)
    data = rand_bytes(20_000_000)
    start(lambda: (s.send(data), s.send_eof()))
    assert read_all(t) == data


def test_half_close():
    a, b = muxes()
    s, t = opened(a, b)
    s.send(b"question")
    s.send_eof()
    assert read_all(t) == b"question"
    t.send(b"answer")
    raises(ConnectionError, s.send, b"more")
    t.send_eof()
    assert read_all(s) == b"answer"
    assert s.recv() == b""
    s.wait_ended()
    t.wait_ended()


def test_data_may_be_sent_before_the_answer():
    a, b = muxes()
    s = a.open(b"x")
    s.send(b"early")
    s.send_eof()
    assert not s.opened
    assert read_all(b.accept(timeout=5)) == b"early"


# -- one stream must not affect the others ---------------------------------------
def test_unread_stream_does_not_block_others():
    a, b = muxes()
    stalled, unread = opened(a, b)
    sender = start(lambda: raises(mux.StreamError, stalled.send, bytes(2_000_000)))
    s, t = opened(a, b)
    for i in range(20):
        s.send(b"%2d" % i)
        assert t.recv(timeout=5) == b"%2d" % i
    assert sender.is_alive()
    assert len(unread._unread) <= mux.MIN_WINDOW
    assert len(unread.recv(2_000_000)) and len(unread.recv(2_000_000, timeout=5))
    unread.reset("enough")
    sender.join(5)
    assert not sender.is_alive()


def test_reset_ends_only_that_stream():
    a, b = muxes()
    s, t = opened(a, b)
    other, other_t = opened(a, b)
    t.reset("broken\n\x1b[31m", code=7)
    e = raises(mux.StreamError, s.recv, timeout=5)
    assert (str(e), e.code) == ("broken??[31m", 7)  # safe to show
    raises(mux.StreamError, s.send, b"x")
    raises(mux.StreamError, s.send_eof)
    raises(mux.StreamError, s.wait_ended)
    raises(mux.StreamError, t.recv)
    s.reset("again")  # no-op
    other.send(b"fine")
    assert other_t.recv(timeout=5) == b"fine"


def test_reset_is_never_mistaken_for_the_end():
    a, b = muxes()
    s, t = opened(a, b)
    s.send(b"part")
    wait_for(lambda: t._unread)
    s.reset("lost")
    wait_for(lambda: t._error)
    assert t.recv() == b"part"
    assert str(raises(mux.StreamError, t.recv)) == "lost"


def test_stream_that_is_reset_soon_after_it_was_opened():
    a, b = muxes()
    s = a.open(b"x")
    t = b.accept(timeout=5)
    t.confirm()
    t.send(b"busy, try later")
    t.reset("gone", patience=5)
    wait_for(lambda: s.failed)
    s.wait_opened(timeout=5)
    assert s.recv(timeout=5) == b"busy, try later"
    raises(mux.StreamError, s.recv, timeout=5)


def test_error_after_all_that_was_sent():
    a, b = muxes(mtu=16 * 1024)
    data = rand_bytes(3_000_000)              # far more than a frame, and than the window
    s, t = opened(a, b)

    def fail():
        s.send(data)
        s.reset("disk failed", 5, patience=10)
    failing = start(fail)
    got = bytearray()
    e = None
    while e is None:
        try:
            got += (piece := t.recv(timeout=10))
            assert piece, "a proper end"
        except mux.StreamError as error:
            e = error
    assert got == data and (str(e), e.code) == ("disk failed", 5)
    failing.join(5)
    assert not failing.is_alive() and s.failed
    raises(mux.StreamError, s.send, b"x")
    wait_for(lambda: not a._streams and not b._streams)


def test_error_does_not_wait_for_ever_for_what_was_sent():
    a, b = muxes()
    s, t = opened(a, b)
    s.send(bytes(mux.MIN_WINDOW + 1000))      # nobody reads that
    t0 = time.monotonic()
    waiting = start(lambda: s.reset("failed", patience=0.5))
    wait_for(lambda: s._resetting)
    raises(ConnectionError, s.send, b"more")  # that could go on for ever
    raises(ConnectionError, s.send_eof)       # and this would look like a proper end
    waiting.join(5)
    assert 0.5 <= time.monotonic() - t0 < 2 and s.failed
    assert len(t.recv(1 << 20)) == mux.MIN_WINDOW
    assert "failed" in str(raises(mux.StreamError, t.recv, timeout=5))

    s, t = opened(a, b)
    s.send(bytes(mux.MIN_WINDOW + 1000))
    waiting = start(lambda: s.reset("failed", patience=60))
    wait_for(lambda: s._resetting)
    s.reset("at once")                        # e.g. by another thread
    waiting.join(5)
    assert not waiting.is_alive()


def test_waiting_for_room_but_not_for_ever():
    a, b = muxes()
    s, t = opened(a, b)

    def since_progress():
        return time.monotonic() - s.last_progress
    s.send(bytes(mux.MIN_WINDOW))
    wait_for(lambda: not s._unsent)
    time.sleep(0.5)
    assert since_progress() >= 0.5
    s.send(bytes(100_000))  # there is no room for it
    assert since_progress() < 0.4  # the wait only starts now
    t0 = time.monotonic()
    with a._lock:
        s._wait_taken(0)
    assert time.monotonic() - t0 < 0.4
    with a._lock:
        s._wait_taken(0.6)
    assert time.monotonic() - t0 >= 0.6 and len(s._unsent) == 100_000

    with a._lock:  # as if some may go, but others have their turn first
        s._credit = 1
        assert since_progress() < 0.4
        s._credit = 0
    with b._lock:
        t._window += 1
        b._urgent_chunk(t, WINDOW_UPDATE, struct.pack(">I", 1))
    wait_for(lambda: len(s._unsent) == 99_999)
    assert since_progress() > 0.6  # a byte is no progress

    reader = threading.Timer(0.5, lambda: [t.recv() for _ in range(4)])
    reader.start()
    with a._lock:
        s._wait_taken(10)
    assert not s._unsent and since_progress() < 0.4


def test_end_while_another_thread_waits_to_send():
    """It must not wait for room that no longer matters, and hear that not all was sent."""
    a, b = muxes()
    s, t = opened(a, b)
    seen = []
    sender = start(lambda: seen.append(raises(ConnectionError, s.send, bytes(2_000_000))))
    wait_for(lambda: not s._credit and len(s._unsent) == s._capacity)
    s.send_eof()
    sender.join(5)
    assert not sender.is_alive() and "already closed" in str(seen)


def test_send_that_times_out_says_how_much_it_took():
    a, b = muxes()
    s, t = opened(a, b)
    data = rand_bytes(2_000_000)
    sent = raises(ConnectionTimeout, s.send, data, timeout=0.3).sent
    assert 0 < sent < len(data)
    start(lambda: (s.send(data[sent:]), s.send_eof()))
    assert read_all(t) == data


def test_nothing_is_waited_for_longer_than_asked():
    a, b = muxes()
    raises(ConnectionTimeout, b.accept, timeout=0.1)
    s = a.open(b"x")
    raises(ConnectionTimeout, s.wait_opened, timeout=0.1)
    raises(ConnectionTimeout, s.recv, timeout=0.1)
    b.accept(timeout=5).confirm()       # and nothing is broken
    s.wait_opened(timeout=5)


def test_negative_size_is_not_the_end():
    a, b = muxes()
    s, t = opened(a, b)
    s.send(b"a")
    raises(ValueError, t.recv, -1)
    assert t.recv(0) == b"" and t.recv(timeout=5) == b"a"


def test_refused_stream():
    a, b = muxes()
    s = a.open(b"secret")
    b.accept(timeout=5).reset("not allowed", code=2)
    e = raises(mux.StreamError, s.wait_opened, timeout=5)
    assert (str(e), e.code, s.opened) == ("not allowed", 2, False)


def _beside_bulk(mtu):
    """-> a connection on which one stream sends without end, and another that is answered"""
    slot = SharedSlot()
    conns = connect(Slot(slot, op=0.01), Slot(slot, op=0.01), mtu=mtu)
    a, b = muxes(conns)

    def handle(s):
        if s.target == b"small":
            echo(s)
        while s.recv():  # without keeping it, as there is no end
            pass
    serve(b, handle)
    bulk = a.open(b"bulk")
    data = rand_bytes(1_000_000)

    def send():
        while True:
            bulk.send(data)
    start(send)
    small = a.open(b"small")
    wait_for(lambda: conns[0].bytes_acked > 200_000, 20)
    return conns[0], small


def test_small_streams_are_not_held_up_by_a_bulk_one():
    """A fair turn is not enough: the connection sends in order, so nothing may be queued."""
    mtu = 16 * 1024
    conn, small = _beside_bulk(mtu)
    acked = conn.bytes_acked
    small.send(b"hello")
    assert small.recv(timeout=20) == b"hello"
    # The frame on its way, the one with this, and at most two before the answer comes.
    assert conn.bytes_acked - acked <= 4 * mtu


def test_answer_beside_a_bulk_stream_comes_with_the_ack():
    mtu = 16 * 1024
    conn, small = _beside_bulk(mtu)
    frames = []
    for i in range(25):
        time.sleep(0.01 * (i % 7))
        acked = conn.bytes_acked
        small.send(b"hello")
        assert small.recv(timeout=20) == b"hello"
        frames.append(math.ceil((conn.bytes_acked - acked) / mtu))
    # The one on its way and the one with this, unless a thread was late
    assert sum(n <= 2 for n in frames) >= 18, frames


class Held:
    """A connection that takes nothing unless told to, and only gives what it is told."""

    def __init__(self):
        self.said, self.told, self.end = [], threading.Condition(), False

    def send_from(self, source):
        pass

    def data_waiting(self):
        pass

    def send_eof(self):
        self.end = True

    def wait_sent(self, timeout):
        pass

    def recv(self, n, timeout=None):
        with self.told:
            self.told.wait_for(lambda: self.said)
            return self.said.pop(0)

    def say(self, data):
        with self.told:
            self.said.append(data)
            self.told.notify_all()


def test_what_the_connection_takes():
    m = Mux(Held())
    assert m.waiting == len(HELLO) and m.take(3) + m.take(100) == HELLO
    assert m.waiting == 0 and m.take(100) == b""
    bulk, small = m.open(b"bulk"), m.open(b"small")
    bulk.send(bytes(100_000))
    small.send(b"hello")
    small.send_eof()
    opens = chunk(OPEN | BY_SENDER, 1, b"bulk") + chunk(OPEN | BY_SENDER, 2, b"small")
    assert len(opens) + 100_005 <= m.waiting < len(opens) + 100_100

    # What is urgent comes first, in pieces if it has to. Then they take turns.
    got = b"".join(m.take(5) for _ in range(20))
    assert got.startswith(opens)
    got += m.take(40_000)
    assert chunk(DATA | BY_SENDER, 2, b"hello") + chunk(END | BY_SENDER, 2) in got
    s = m.open(b"late")
    s.send(b"!")
    got += m.take(3 * mux.MAX_CHUNK)            # not behind all that bulk sends
    assert chunk(OPEN | BY_SENDER, 3, b"late") in got
    assert chunk(DATA | BY_SENDER, 3, b"!") in got and bulk._unsent

    bulk.reset("enough")                        # withdraws the rest
    s.reset("and this")
    while m.waiting:
        got += (piece := m.take(1000))
        assert piece
    assert got.endswith(chunk(mux.RESET | BY_SENDER, 3, b"\0and this"))
    assert m.take(1000) == b"" and not m._offered and not m._urgent_size
    off = 0                                     # nothing but whole chunks
    while off < len(got):
        off += HEADER.size + HEADER.unpack_from(got, off)[2]
    assert off == len(got)


def _turns(count):
    """-> a `Mux`, a function that gives the numbers of the next streams that have a turn, so
    many streams with much to send, and one that has nothing yet"""
    m = Mux(Held())
    *busy, small = [m.open(b"x") for _ in range(count + 1)]
    m.take(1000)

    def turns(n):
        return [HEADER.unpack_from(m.take(HEADER.size + mux.MAX_CHUNK))[1] for _ in range(n)]
    for s in busy:
        s.send(bytes(200_000))
    return m, turns, busy, small


def test_stream_that_had_nothing_to_send_goes_first():
    m, turns, _, small = _turns(5)
    turns(7)
    data = bytes(mux.MAX_CHUNK)
    small.send(data)
    assert turns(1) == [6]                           # not behind the five
    got = []
    for _ in range(12):                              # but they get their turns
        small.send(data)
        got += turns(1)
    assert sorted(got) == sorted([1, 2, 3, 4, 5, 6] * 2)


def test_last_byte_of_a_stream_gets_its_turn():
    m, turns, _, small = _turns(0)
    small.send(bytes(2 * mux.MAX_CHUNK + 1))
    assert turns(2) == [1, 1] and m.waiting
    assert m.take(1000) == chunk(DATA | BY_SENDER, 1, b"\0") and not m.waiting


def test_stream_that_waited_for_room_does_not_go_first():
    m, turns, busy, _ = _turns(3)
    busy[0]._credit = mux.MAX_CHUNK
    assert turns(6) == [1, 2, 3, 2, 3, 2]
    busy[0]._credit = 1_000_000
    m._schedule(busy[0])
    assert turns(3) == [3, 2, 1]


def _reading(window=None):
    """-> a `Mux`, its connection, and two streams which the peer has opened"""
    m = Mux(conn := Held())
    conn.say(HELLO)
    conn.say(chunk(OPEN | BY_SENDER, 1, b"bulk") + chunk(OPEN | BY_SENDER, 2, b"small"))
    bulk, small = m.accept(timeout=5), m.accept(timeout=5)
    for s in (bulk, small):
        s.confirm()
        s._limit = s._window = window or s._limit
    m.take(1000)
    assert not m.waiting
    return m, conn, bulk, small


def test_ack_waits_for_the_answer_of_a_stream_whatever_others_do():
    m, conn, bulk, small = _reading(window=1_000_000)

    def wait_after(number, s, answer=b""):
        """-> how long the ACK of some data is held back"""
        time.sleep(1.5 * REPLY_WAIT)
        conn.say(chunk(DATA | BY_SENDER, number, bytes(1000)))
        s.recv(timeout=5)
        wait = m.reply_wait(s._ack_delay._accepted_at)
        if answer:
            s._ack_delay._queued_at = 0.0
            s.send(answer)
            s._ack_delay._queued_at = s._ack_delay._accepted_at + REPLY_WAIT / 2  # in time
        m.take(100_000)
        return wait

    for _ in range(2):                               # twice, in case it was slow to confirm
        wait_after(2, small, b"yes")
    wait_after(1, bulk)                              # may answer, for all we know
    for _ in range(5):
        assert not wait_after(1, bulk)               # but doesn't
        assert wait_after(2, small, b"yes") > 0.9 * REPLY_WAIT


def test_ack_waits_for_a_larger_window_if_the_peer_needs_one():
    m, conn, bulk, _ = _reading(window=30_000)
    bulk._ack_delay._replies = 0
    for n, waits in ((15_000, False), (5_000, True)):
        time.sleep(1.5 * REPLY_WAIT)
        conn.say(chunk(DATA | BY_SENDER, 1, bytes(n)))
        wait_for(lambda: bulk._unread)
        assert (m.reply_wait(bulk._ack_delay._accepted_at) > 0) == waits
        bulk._unread.clear()                         # without making room
        bulk._ack_delay._replies = 0
        bulk._ack_delay._queued_at = 0.0
    bulk._window = 30_000
    time.sleep(1.5 * REPLY_WAIT)
    conn.say(chunk(END | BY_SENDER, 1))              # the app may end our side as well
    assert bulk.recv(timeout=5) == b""
    assert m.reply_wait(bulk._ack_delay._accepted_at) > 0


def test_larger_window_goes_along_with_data_unless_the_peer_needs_it():
    """In a frame of its own, it would be in the way of an answer that comes just after."""
    m, conn, bulk, small = _reading(window=40_000)

    def take():
        """What goes along with some data, without that"""
        small.send(b"x")
        out, data = m.take(1000), chunk(DATA, 2, b"x")
        assert out.endswith(data) and not m.waiting
        return out.removesuffix(data)
    m._extra = mux.EXTRA_WINDOW                      # it doesn't grow
    conn.say(chunk(DATA | BY_SENDER, 1, bytes(15_000)))
    assert len(bulk.recv(timeout=5)) == 15_000
    assert not m.waiting
    assert m.take(1000) == b""
    assert take() == chunk(WINDOW_UPDATE, 1, struct.pack(">I", 15_000))
    assert bulk._window == 40_000

    for size, left in ((15_000, 25_000), (10_000, 15_000)):
        conn.say(chunk(DATA | BY_SENDER, 1, bytes(size)))
        wait_for(lambda left=left: bulk._window == left)
    assert len(bulk.recv(timeout=5)) == 25_000
    assert m.take(1000) == chunk(WINDOW_UPDATE, 1, struct.pack(">I", 25_000))

    conn.say(chunk(DATA | BY_SENDER, 1, bytes(15_000)))
    for read, enough in ((9_000, False), (1_000, True)):
        bulk.recv(read, timeout=5)                   # a quarter of all that it may send
        assert bool(m._room) == enough and not m.waiting
    bulk.recv(timeout=5)
    take()
    assert bulk._window == 40_000 and not m._room

    conn.say(chunk(DATA | BY_SENDER, 1, bytes(15_000)))
    bulk.recv(timeout=5)
    conn.say(chunk(END | BY_SENDER, 1))              # needs none any more
    assert bulk.recv(timeout=5) == b""
    assert take() == b""


def test_says_when_something_small_has_to_wait_for_a_lot():
    m = Mux(Held())
    bulk, small = m.open(b"bulk"), m.open(b"small")
    m.take(1000)

    def hurried():
        now, until, m._hurried_until = time.monotonic(), m._hurried_until, 0.0
        assert not m.hurried(now)
        m._hurried_until = until
        hurried = m.hurried(now)
        assert not m.hurried(now + mux.HURRY)        # not for ever
        m._hurried_until = 0.0
        return hurried

    small.send(b"alone")
    m.take(1000)
    assert not hurried()
    bulk.send(bytes(250_000))
    m.take(60_000)
    assert not hurried()                      # only one
    small.send(b"hello")
    m.take(60_000)
    assert hurried()

    bulk._credit = small._credit = 10_000_000
    bulk.send(bytes(100_000))
    small.send(bytes(mux.MAX_CHUNK + 5))             # the end of something larger isn't small
    m.take(100_000)
    assert not small._unsent and bulk._unsent and not hurried()
    m.take(1_000_000)
    bulk.send(bytes(50_000))
    small.send(b"hello")
    m.take(60_000)
    assert not hurried()                      # there isn't much else
    bulk.send(bytes(200_000))
    small.send(b"hello")
    m.take(60_000)
    assert hurried()
    bulk.send(bytes(50_000))
    m.open(b"new").send(b"hello")                    # all that it ever sends
    m.take(20_000)
    assert hurried()


def test_nothing_is_taken_beyond_the_window():
    m = Mux(conn := Held())
    s = m.open(b"x")
    start(lambda: raises(mux.StreamError, s.send, bytes(2_000_000)))
    total = 0
    while total < mux.MIN_WINDOW:
        total += len(m.take(50_000))
    wait_for(lambda: s._unsent)
    total += len(m.take(50_000))
    assert not m.waiting
    assert mux.MIN_WINDOW < total < mux.MIN_WINDOW + 1000 and s._unsent
    conn.say(HELLO)
    conn.say(chunk(WINDOW_UPDATE, 1, struct.pack(">I", 5)))
    wait_for(lambda: m.waiting)
    assert m.waiting == 5 and m.take(1000) == chunk(DATA | BY_SENDER, 1, bytes(5))
    assert not m.waiting
    s.reset("enough")


def test_buffer_grows_for_a_stream_that_fills_frames_within_a_total():
    m = Mux(Held())
    streams = [m.open(b"x") for _ in range(3)]
    for s in streams:
        s._credit = 1 << 40
        start(lambda s=s: raises(mux.StreamError, s.send, bytes(100_000_000)))

    def drain():
        wait_for(lambda: all(len(s._unsent) == s._capacity for s in streams))
        m.take(1 << 30)
    m._extra_buffer = mux.EXTRA_BUFFER - 2 * mux.MAX_BUFFER
    for _ in range(8):
        drain()
    assert m._extra_buffer <= mux.EXTRA_BUFFER
    assert mux.MAX_BUFFER in [s._capacity for s in streams]
    assert max(s._capacity for s in streams) == mux.MAX_BUFFER
    for s in streams:
        s.reset("enough")
    assert m._extra_buffer == mux.EXTRA_BUFFER - 2 * mux.MAX_BUFFER

    s = m.open(b"interactive")                  # small writes need no more
    for _ in range(100):
        s.send(bytes(1000))
        m.take(1 << 30)
    assert s._capacity == mux.MIN_BUFFER


def test_whole_window_fits_in_a_frame():
    """Else what is left of it gets a frame for itself, before the peer can allow more."""
    m = Mux(Held())
    s = m.open(b"x")
    s._credit = mux.MAX_WINDOW
    s._unsent += bytes(2 * mux.MAX_WINDOW)
    m._schedule(s)
    for mtu in (SEGMENT, 1024 * 1024):
        packer = SegmentPacker(mtu)
        used = sum(packer.pack(m)[0] for _ in range(PER_FRAME))
        assert used > mux.MAX_WINDOW and not m.waiting
        s._credit = mux.MAX_WINDOW
        s._unsent += bytes(mux.MAX_WINDOW)
        m._schedule(s)


def test_buffer_grows_whatever_the_size_of_a_send():
    m = Mux(Held())
    s = m.open(b"x")
    s._credit = 1 << 40

    def send():
        while True:
            s.send(bytes(64 * 1024))            # fits in exactly
    start(lambda: raises(mux.StreamError, send))
    for _ in range(8):
        wait_for(lambda: len(s._unsent) == s._capacity)
        m.take(1 << 30)
    assert s._capacity > mux.MIN_BUFFER
    s.reset("enough")


def test_buffer_grows_if_it_was_full_since_it_was_last_empty():
    m = Mux(Held())
    s = m.open(b"x")
    s._credit = 1 << 40
    s.send(bytes(mux.MIN_BUFFER))
    m.take(100_000)                             # an earlier frame takes a part of it,
    s.send(bytes(1000))                         # and the app doesn't make up for that
    assert 0 < len(s._unsent) < mux.MIN_BUFFER == s._capacity
    m.take(1 << 30)
    assert not s._unsent and s._capacity == 2 * mux.MIN_BUFFER
    for _ in range(5):                          # but it has to be full again to grow again
        s.send(bytes(1000))
        m.take(1 << 30)
    assert s._capacity == 2 * mux.MIN_BUFFER
    s.reset("enough")


def test_close_waits_until_everything_is_taken():
    m = Mux(conn := Held())
    m.take(100)
    m.open(b"x")
    closing = start(m.close)
    wait_for(lambda: m._closing)
    time.sleep(0.1)
    assert closing.is_alive() and not conn.end
    got = m.take(20)                            # the reset isn't complete yet
    time.sleep(0.1)
    assert closing.is_alive() and not conn.end
    got += m.take(100)
    closing.join(5)
    assert conn.end and got.endswith(b"closed")


def test_nothing_is_left_waiting_after_the_end():
    """Else our FIN would never be sent."""
    m = Mux(conn := Held())
    m.open(b"x").send(b"data")
    assert m.waiting
    m.take(3)                                   # but what has begun has to be completed
    conn.say(HELLO)
    conn.say(b"")
    wait_for(lambda: conn.end)
    assert m.take(100) == HELLO[3:] and not m.waiting


def test_connection_that_has_a_mux_takes_no_other_data():
    a, b = muxes(conns := pair())
    raises(ConnectionError, conns[0].send, b"x")
    raises(ConnectionError, Mux, conns[0])
    s, t = opened(a, b)
    s.send(b"fine")
    assert t.recv(timeout=5) == b"fine"


# -- windows -------------------------------------------------------------------
def test_window_grows_for_a_stream_that_is_read_within_a_total():
    a, b = muxes()
    s, t = opened(a, b)
    start(s.send, bytes(30_000_000))
    got = 0
    while got < 10_000_000:
        got += len(t.recv(timeout=5))
    assert t._limit == mux.MAX_WINDOW
    assert b._extra == mux.MAX_WINDOW - mux.MIN_WINDOW
    b._extra = mux.EXTRA_WINDOW
    s2, t2 = opened(a, b)
    start(s2.send, bytes(3_000_000))
    got = 0
    while got < 2_000_000:
        got += len(t2.recv(timeout=5))
    assert t2._limit == mux.MIN_WINDOW


# -- the end, and lost connections -----------------------------------------------
def test_close():
    a, b = pair()
    result = []

    def peer():
        with Mux(b) as m:
            s = m.accept()
            s.confirm()
            result.append(read_all(s))
            result.append(m.accept())
        b.close()
        b.shutdown()

    t = start(peer)
    data = rand_bytes(3_000_000)
    with Mux(a) as m:
        done, open_ = m.open(b"x"), m.open(b"never ended")
        done.send(data)
        done.send_eof()
    a.close()
    a.shutdown()
    t.join(5)
    assert not t.is_alive() and result == [data, None]
    raises(mux.StreamError, open_.recv)
    raises(ConnectionError, m.open, b"y")


def test_streams_not_accepted_before_the_peer_closed_are_not_lost():
    a, b = muxes()
    for i in range(3):
        s = a.open(b"%d" % i)
        s.send(b"data %d" % i)
        s.send_eof()
    unfinished = a.open(b"3")
    unfinished.send(b"part")
    a.close()  # resets that one
    wait_for(lambda: b._over)
    for i in range(3):
        s = b.accept()
        s.confirm()  # too late, but harmless
        assert (s.target, read_all(s)) == (b"%d" % i, b"data %d" % i)
    assert b.accept() is None


def test_close_fails_if_the_peer_has_closed_before_all_was_sent():
    a, b = muxes()
    s, t = opened(a, b)
    s.send(bytes(mux.MIN_WINDOW + 1000))
    s.send_eof()
    t.send_eof()  # and reads nothing
    b.close()
    wait_for(lambda: a._over)
    assert "before all" in str(raises(ConnectionError, a.close))


def test_reset_drops_what_was_not_read_even_after_the_end():
    a, b = muxes()
    s, t = opened(a, b)
    s.send(b"data")
    s.send_eof()
    t.send_eof()
    wait_for(lambda: t._finished)
    t.reset("not interested")
    raises(mux.StreamError, t.recv)  # not b"", as if it had been empty
    raises(mux.StreamError, t.confirm)


def test_unread_data_counts_until_it_is_read_or_dropped():
    a, b = muxes()
    streams = [opened(a, b) for _ in range(3)]

    def send(s):
        try:
            s.send(bytes(8_000_000))
        except mux.StreamError:
            pass
    for s, t in streams:
        start(send, s)
        while t._limit < mux.MAX_WINDOW:
            t.recv(timeout=5)
        t.send_eof()
        wait_for(lambda t=t: len(t._unread) > mux.MIN_WINDOW)
    extra = b._extra
    assert extra == 3 * (mux.MAX_WINDOW - mux.MIN_WINDOW)
    (s1, t1), (_, t2), (_, t3) = streams
    s1.reset("lost")
    wait_for(lambda: t1.failed)
    assert b._extra == extra
    raises(mux.StreamError, read_all, t1)
    t2.reset("enough")
    t3.reset("enough")
    assert b._extra == 0


def test_lost_connection_fails_all_streams():
    a, b = muxes()
    s, t = opened(a, b)
    waiting = []
    thread = start(lambda: waiting.append(raises(mux.StreamError, s.recv)))
    time.sleep(0.05)
    b.abort("gone")
    thread.join(5)
    assert "gone" in str(waiting[0])
    assert "gone" in str(raises(ConnectionError, a.accept))
    assert "gone" in str(raises(ConnectionError, a.open, b"x"))
    raises(mux.StreamError, t.send, b"x")


# -- untrusted peers -------------------------------------------------------------
def test_peer_that_is_no_mux():
    for says, ends in ((b"hello world", False), (b"CS", True), (b"", True),
                       (HELLO[:-1] + b"\x09", False)):
        a, b = pair()
        m = Mux(a)
        b.send(says)
        if ends:
            b.send_eof()
        assert "both sides" in str(raises(ConnectionError, m.wait_ready)), says
        wait_for(lambda: b._protocol.error)
        assert "both sides" in b._protocol.error


def test_silent_peer_is_no_mux():
    before, mux.HELLO_TIMEOUT = mux.HELLO_TIMEOUT, 0.2
    try:
        a, _ = pair()
        assert "both sides" in str(raises(ConnectionError, Mux(a).wait_ready))
    finally:
        mux.HELLO_TIMEOUT = before


def test_invalid_data_ends_the_connection():
    new = chunk(OPEN | BY_SENDER, 1, b"x")
    data = DATA | BY_SENDER
    too_much = b"".join(chunk(data, 1, bytes(mux.MAX_CHUNK))
                        for _ in range(mux.MIN_WINDOW // mux.MAX_CHUNK))
    for what, says in {
        "unknown type": new + chunk(99 | BY_SENDER, 1),
        "type 0": new + chunk(BY_SENDER, 1),
        "long chunk": chunk(OPEN | BY_SENDER, 1, length=mux.MAX_CHUNK + 1),
        "long target": chunk(OPEN | BY_SENDER, 1, bytes(mux.MAX_TARGET + 1)),
        "number skipped": chunk(OPEN | BY_SENDER, 2, b"x"),
        "number used twice": new + new,
        "opens ours": chunk(OPEN, 1, b"x"),
        "never opened": chunk(data, 1, b"x"),
        "ours, never opened": chunk(DATA, 1, b"x"),
        "stream 0": chunk(data, 0, b"x"),
        "confirms its own": new + chunk(mux.OPENED | BY_SENDER, 1),
        "beyond the window": new + too_much + chunk(data, 1, b"x"),
        "after the end": new + chunk(END | BY_SENDER, 1) + chunk(data, 1, b"x"),
        "short window update": new + chunk(WINDOW_UPDATE | BY_SENDER, 1, b"abc"),
        "reset without a code": new + chunk(mux.RESET | BY_SENDER, 1),
    }.items():
        a, b = pair()
        m = Mux(a)
        b.send(HELLO + says)
        wait_for(lambda: m._over)
        assert "invalid data" in str(m._error), (what, m._error)
        wait_for(lambda: b._protocol.error)
        assert "invalid data" in b._protocol.error, what
    a, b = pair()
    m = Mux(a)
    b.send(HELLO + new[:-1])
    b.send_eof()
    wait_for(lambda: m._over)
    assert "incomplete" in str(m._error)


def test_what_was_under_way_to_a_dropped_stream_is_ignored():
    a, b = pair()
    m = Mux(a)
    b.send(HELLO + chunk(OPEN | BY_SENDER, 1, b"x"))
    m.accept(timeout=5).reset("no")
    late = [chunk(kind | BY_SENDER, 1, payload) for kind, payload in (
        (DATA, b"late"), (WINDOW_UPDATE, struct.pack(">I", 5)), (END, b""), (mux.RESET, b"\0"))]
    b.send(b"".join(late) + chunk(OPEN | BY_SENDER, 2, b"y"))
    assert m.accept(timeout=5).target == b"y"


def test_too_many_streams():
    a, b = pair()
    m = Mux(a)
    b.send(HELLO + b"".join(chunk(OPEN | BY_SENDER, i, b"x")
                            for i in range(1, mux.MAX_STREAMS + 3)))
    got = b.recv_exact(len(HELLO))
    for i in (1, 2):
        kind, number, length = HEADER.unpack(b.recv_exact(HEADER.size, timeout=5))
        got = b.recv_exact(length)
        assert (kind, number, got[1:]) == (mux.RESET, mux.MAX_STREAMS + i, b"too many streams")
    for _ in range(mux.MAX_STREAMS):
        m.open(b"ours count separately")
    raises(mux.StreamError, m.open, b"one more")


def test_flood_of_requests_is_not_buffered():
    """Each needs an answer, but the peer doesn't take any."""
    a, b = pair(recv_buffer=1000, compress=False)  # or all answers fit in one frame
    m = Mux(a)
    b.send(HELLO)
    n = 100_000
    start(b.send, b"".join(chunk(OPEN | BY_SENDER, i, b"x") for i in range(1, n)))
    wait_for(lambda: len(m._urgent) >= mux.MAX_URGENT, 20)
    time.sleep(0.3)
    assert len(m._urgent) <= mux.MAX_URGENT
    b.abort("gone")  # which we notice, though we are not reading
    wait_for(lambda: m._over)
    wait_for(lambda: not m._reader.is_alive())
    raises(ConnectionError, m.accept)
    assert not m._streams


if __name__ == "__main__":
    main(globals(), workers=1)
