"""`Mux`: many streams over one connection."""
import struct
import threading
import time

from _util import Slot, connect, main, pair, raises, rand_bytes, synced_pair, wait_for

from clipstream import mux
from clipstream.mux import BY_SENDER, DATA, END, HEADER, HELLO, OPEN, WINDOW_UPDATE, Mux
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
    t.flush()
    t.reset("gone")
    wait_for(lambda: s.failed)
    s.wait_opened(timeout=5)
    assert s.recv(timeout=5) == b"busy, try later"
    raises(mux.StreamError, s.recv, timeout=5)


def test_flush_waits_for_room_but_not_for_ever():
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
    s.flush()
    assert time.monotonic() - t0 < 0.4
    s.flush(0.6)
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
    s.flush(10)
    assert not s._unsent and since_progress() < 0.4


def test_send_that_times_out_says_how_much_it_took():
    a, b = muxes()
    s, t = opened(a, b)
    data = rand_bytes(2_000_000)
    sent = raises(ConnectionTimeout, s.send, data, timeout=0.3).sent
    assert 0 < sent < len(data)
    start(lambda: (s.send(data[sent:]), s.send_eof()))
    assert read_all(t) == data


def test_refused_stream():
    a, b = muxes()
    s = a.open(b"secret")
    b.accept(timeout=5).reset("not allowed", code=2)
    e = raises(mux.StreamError, s.wait_opened, timeout=5)
    assert (str(e), e.code, s.opened) == ("not allowed", 2, False)


def test_small_streams_are_not_held_up_by_a_bulk_one():
    """A fair turn is not enough: the connection sends in order, so little may be queued."""
    slot = SharedSlot()
    conns = connect(Slot(slot, op=0.01), Slot(slot, op=0.01), mtu=16 * 1024)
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
    queued = a._pacer._sent - conns[0].bytes_acked
    assert queued <= 200_000, queued  # of the 8 MiB that the connection would take
    small.send(b"hello")
    acked = conns[0].bytes_acked
    assert small.recv(timeout=20) == b"hello"
    assert conns[0].bytes_acked - acked < 400_000


def test_pacer():
    p = mux._Pacer()
    sent = acked = 0

    def round_trip(frame, busy=True):
        """The connection takes up to ``frame`` bytes at a time."""
        nonlocal sent, acked
        while busy and (room := p.room(acked)) > 0:
            p.sent(room); sent += room
        take = min(frame, sent - acked)
        acked += take
        p.room(acked)

    for frame in (256 * 1024, 1024 * 1024, 70 * 1024):
        for _ in range(60):
            round_trip(frame)
        # Enough to fill the next frame, but not many more.
        assert 2 * frame <= p.limit <= max(5 * frame, mux.MIN_QUEUED), (frame, p.limit)
    before = p.limit
    for _ in range(50):  # small requests say nothing about the size of a frame
        p.sent(10); sent += 10
        round_trip(1 << 20, busy=False)
    assert p.limit <= 2 * before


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
    a, b = pair(recv_buffer=1000)
    m = Mux(a)
    b.send(HELLO)
    n = 100_000
    start(b.send, b"".join(chunk(OPEN | BY_SENDER, i, b"x") for i in range(1, n)))
    wait_for(lambda: len(m._urgent) >= mux.MAX_URGENT, 20)
    time.sleep(0.3)
    assert len(m._urgent) <= mux.MAX_URGENT
    b.abort("gone")  # which we notice, though we are not reading
    wait_for(lambda: m._over)
    wait_for(lambda: not m._reader.is_alive() and not m._writer.is_alive())
    raises(ConnectionError, m.accept)
    assert not m._streams


if __name__ == "__main__":
    main(globals(), workers=1)
