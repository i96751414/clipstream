"""What a `Mux` lets an ACK wait for, and what it only sends along with data. By a clock that we
move, as all of this is over within milliseconds."""
import contextlib
import types
from unittest import mock

from _util import main, wait_for
from test_mux import Held, _reading, chunk

from clipstream import mux
from clipstream.mux import BY_SENDER, DATA, END, HELLO, OPEN, OPENED, Mux
from clipstream.pacing import MORE, REPLY_WAIT


@contextlib.contextmanager
def _clock():
    clock = types.SimpleNamespace(now=1000.0)
    clock.monotonic = lambda: clock.now
    with mock.patch.object(mux, "time", clock):
        yield clock


def _requested(conn, number):
    """The peer opens a stream and asks for something, without waiting for an answer."""
    conn.say(chunk(OPEN | BY_SENDER, number, b"web") + chunk(DATA | BY_SENDER, number, b"?"))


def test_peer_learns_that_a_stream_is_open_along_with_the_answer():
    """A frame only for that would be in the way of the answer, unless the peer waits for it."""
    m = Mux(conn := Held())
    conn.say(HELLO)
    m.take(1000)
    _requested(conn, 1)
    s = m.accept(timeout=5)
    wait_for(lambda: s._unread)
    s.confirm()
    assert not m.waiting and m.take(1000) == b""
    s.send(b"!")
    assert m.take(1000) == chunk(OPENED, 1) + chunk(DATA, 1, b"!") and not m.waiting

    conn.say(chunk(OPEN | BY_SENDER, 2, b"socks"))
    m.accept(timeout=5).confirm()                    # it has nothing to send until then
    assert m.take(1000) == chunk(OPENED, 2)

    with _clock() as clock:                    # no answer: it may want to know all the same
        _requested(conn, 3)
        s = m.accept(timeout=5)
        wait_for(lambda: s._unread)
        s.confirm()
        clock.now += 0.9 * mux.CONFIRM
        assert not m.waiting
        clock.now += 0.2 * mux.CONFIRM
        assert m.waiting
        assert m.take(1000) == chunk(OPENED, 3) and not m.waiting

        streams = []
        for number in (4, 5):                  # as soon as the first has waited so long
            _requested(conn, number)
            streams.append(m.accept(timeout=5))
            wait_for(lambda: streams[-1]._unread)
            streams[-1].confirm()
            clock.now += 0.6 * mux.CONFIRM
        assert m.waiting
        assert m.take(1000) == chunk(OPENED, 4) + chunk(OPENED, 5)

        streams[0].send(b"!")                  # and after what the last frame had no room for
        said = m.take(3)
        conn.say(chunk(OPEN | BY_SENDER, 6, b"web") + chunk(DATA | BY_SENDER, 6, b"?")
                 + chunk(END | BY_SENDER, 6))
        s = m.accept(timeout=5)
        assert s.recv() == b"?" and s.recv() == b""
        s.confirm()                            # the peer has ended, so it doesn't wait either
        said += m.take(1000)
        assert said == chunk(DATA, 4, b"!") + chunk(OPENED, 6)


def test_ack_waits_no_longer_than_for_the_last_answer():
    with _clock() as clock:
        m, conn, bulk, small = _reading(window=1_000_000)
        clock.now += 1
        for s in (bulk, small):
            conn.say(chunk(DATA | BY_SENDER, s._key[1], b"?"))
            wait_for(lambda s=s: s._unread)
        now = clock.now
        assert abs(m.reply_wait(now) - REPLY_WAIT) < 1e-6
        small.send(b"!")
        assert abs(m.reply_wait(now) - REPLY_WAIT) < 1e-6  # the other may answer, too
        bulk.send(b"!")
        assert 0 < m.reply_wait(now) <= MORE + 1e-6

        clock.now += 1
        bulk._window = 600_000
        conn.say(chunk(DATA | BY_SENDER, 1, bytes(200_000)[:mux.MAX_CHUNK]) * 7)
        wait_for(lambda: bulk._window < 500_000)
        bulk._ack_delay.skip()
        m._find_answer_until()
        assert m.reply_wait(clock.now) > 0           # for a larger window
        bulk.recv(1_000_000)
        assert m.reply_wait(clock.now) == 0


def test_new_streams_are_expected_to_answer_as_fast_as_the_last_ones():
    with _clock() as clock:
        m = Mux(conn := Held())
        conn.say(HELLO)

        def waits(number, took):
            """-> whether the ACK waits for an answer that needs so long"""
            clock.now += 1
            _requested(conn, number)
            s = m.accept(timeout=5)
            wait_for(lambda: s._unread)
            s.confirm()
            wait = m.reply_wait(clock.now)
            clock.now += took
            s.send(b"!")
            s.send(b"and more")                      # says nothing about the first
            m.take(1000)
            return wait > 0
        slow = 2 * REPLY_WAIT
        assert [waits(n + 1, took) for n, took in enumerate((slow, 0, slow, slow, slow, 0, 0))
                ] == [True, True, True, True, False, False, True]
        m._slow = 1
        conn.say(chunk(OPEN | BY_SENDER, 8, b"ssh"))
        m.accept(timeout=5).send(b"hello")           # without being asked
        assert m._slow == 0

        clock.now += 1
        mine = m.open(b"x")                          # ours is no such stream
        m._slow = 9
        conn.say(chunk(DATA, 1, b"?"))
        wait_for(lambda: mine._unread)
        assert m.reply_wait(clock.now) > 0


if __name__ == "__main__":
    main(globals())
