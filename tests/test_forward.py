"""`forward`: real TCP connections on this machine, over a modelled clipboard."""
import contextlib
import errno
import ipaddress
import logging
import socket
import struct
import sys
import threading
import time
from unittest import mock

from _util import Slot, connect, main, pair, raises, rand_bytes, wait_for

import clipstream.forward as forward_module
from clipstream import socks
from clipstream.forward import AllowList, Door, Target, _relay, forward
from clipstream.mux import Mux, StreamError
from clipstream.stream import ConnectionError
from clipstream.transport import SharedSlot

LOCAL = "127.0.0.1"


class Messages(logging.Handler):
    def __init__(self):
        super().__init__()
        self.all = []

    def emit(self, record):
        self.all.append(record.getMessage())

    def wait_for(self, text):
        wait_for(lambda: any(text in m for m in self.all))


messages = Messages()
log = logging.getLogger("clipstream")
log.addHandler(messages)
log.setLevel(logging.INFO)
log.propagate = False


def start(fn, *args):
    t = threading.Thread(target=fn, args=args, daemon=True)
    t.start()
    return t


class Service:
    """Listens on a free port, and runs ``handle`` for each connection."""

    def __init__(self, handle):
        self.sock = socket.create_server((LOCAL, 0))
        self.port = self.sock.getsockname()[1]
        self.target = Target(LOCAL, self.port)

        def loop():
            while True:
                conn, _ = self.sock.accept()
                conn.settimeout(10)
                start(handle, conn)
        start(loop)


def upper(sock):
    """Answers once it has seen the end of the question."""
    with sock:
        sock.sendall(read_all(sock).upper())


def echo(sock):
    with sock, contextlib.suppress(OSError):
        while data := sock.recv(65536):
            sock.sendall(data)


def read_all(sock):
    got = bytearray()
    while data := sock.recv(65536):
        got += data
    return bytes(got)


def ask(port, data):
    with socket.create_connection((LOCAL, port), 10) as s:
        sender = start(lambda: (s.sendall(data), s.shutdown(socket.SHUT_WR)))
        got = read_all(s)
        sender.join(5)
        return got


class Forwarding:
    """Both ends. ``a`` has the doors, and ``b`` allows the targets."""

    def __init__(self, doors, allow=(), everything=False, op=0.0, ends=None):
        slot = SharedSlot()
        self.a, self.b = connect(*(ends or (Slot(slot, op), Slot(slot, op))))
        self.errors = {}
        ready = [threading.Event(), threading.Event()]
        for name, args, event in (("a", (self.a, doors, AllowList()), ready[0]),
                                  ("b", (self.b, [], AllowList(allow, everything)), ready[1])):
            start(self._run, name, args, event)
        assert all(e.wait(5) for e in ready), self.errors

    def _run(self, name, args, event):
        try:
            forward(*args, on_ready=event.set)
        except Exception as e:
            self.errors[name] = str(e)


class Unreachable:
    """A target that refuses connections. It keeps its port, or another test that runs at the
    same time might get that."""

    def __init__(self):
        # Not just a bound socket: macOS doesn't answer who connects to that.
        with socket.create_server((LOCAL, 0)) as listener:
            self.target = Target(LOCAL, listener.getsockname()[1])
            self.socks = socket.create_connection(self.target, 10), listener.accept()[0]


def is_reset(sock):
    """The connection breaks, instead of just ending."""
    try:
        read_all(sock)
        return False
    except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
        return True


# -- a port for each target ------------------------------------------------------
class OneWay(Slot):
    """Reads one slot, and writes another."""
    same_slot = False

    def __init__(self, source, target):
        super().__init__(source)
        self.write = Slot(target).write


def test_with_a_slot_for_each_direction():
    x, y = SharedSlot(), SharedSlot()
    test_programs_and_services((OneWay(x, y), OneWay(y, x)))


def test_programs_and_services(ends=None):
    one, two = Service(upper), Service(echo)
    d1, d2 = Door(0, one.target), Door(0, two.target)
    Forwarding([d1, d2], [str(one.target), str(two.target)], ends=ends)
    bad = []

    def program(i):
        data = b"%d" % i * (100 + 5000 * i)
        if ask(d1.port, data) != data.upper() or ask(d2.port, data) != data:
            bad.append(i)
    threads = [start(program, i) for i in range(20)]
    for t in threads:
        t.join(20)
        assert not t.is_alive(), "stalled"
    assert not bad
    big = rand_bytes(5_000_000)
    assert ask(d2.port, big) == big
    messages.wait_for(f"opened {one.target}")


def test_doors_are_for_this_machine_only():
    assert Door(0).sock.getsockname()[0] == LOCAL


def test_refused_targets():
    s = Service(echo)
    nobody = Unreachable()
    door, unreachable = Door(0, s.target), Door(0, nobody.target)
    Forwarding([door, unreachable], [str(unreachable.target)])
    for d, why in ((door, "not allowed"), (unreachable, "refused")):
        with socket.create_connection((LOCAL, d.port), 10) as sock:
            assert is_reset(sock)
        messages.wait_for(f"{d.target}: ")
        assert any(why in m for m in messages.all if str(d.target) in m), messages.all
    messages.wait_for(f"refused {s.target}: not allowed")


def test_nothing_is_allowed_by_default():
    s = Service(echo)
    door = Door(0, s.target)
    Forwarding([door])
    with socket.create_connection((LOCAL, door.port), 10) as sock:
        assert is_reset(sock)


def reset(sock):
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                    struct.pack("hh" if sys.platform == "win32" else "ii", 1, 0))
    sock.close()


def test_broken_connections_never_look_complete():
    # The service breaks off
    def breaks(sock):
        sock.sendall(b"part")
        sock.recv(4)
        reset(sock)
    s = Service(breaks)
    door = Door(0, s.target)
    Forwarding([door], [str(s.target)])
    with socket.create_connection((LOCAL, door.port), 10) as sock:
        assert sock.recv(4) == b"part"
        sock.sendall(b"go on")
        assert is_reset(sock)

    # ... or the program
    seen, started = [], threading.Event()

    def listens(sock):
        assert sock.recv(4) == b"part"
        started.set()
        seen.append(is_reset(sock))
    s = Service(listens)
    door = Door(0, s.target)
    Forwarding([door], [str(s.target)])
    sock = socket.create_connection((LOCAL, door.port), 10)
    sock.sendall(b"part")
    assert started.wait(5)
    reset(sock)
    wait_for(lambda: seen)
    assert seen == [True]


def test_connection_to_a_service_breaks_if_we_die_just_after_it_was_made():
    seen = []
    s = Service(lambda sock: seen.append(is_reset(sock)))
    forward_module._connect(s.target, 5).close()  # as the system does when a process ends
    wait_for(lambda: seen)
    assert seen == [True]


def test_connection_to_a_service_is_set_to_break_before_it_is_made():
    s, before = Service(echo), []

    def connect_and_note(sock, address, real=socket.socket.connect):
        before.append(sock.getsockopt(socket.SOL_SOCKET, socket.SO_LINGER, 8))
        real(sock, address)
    with mock.patch.object(socket.socket, "connect", connect_and_note):
        forward_module._connect(s.target, 5).close()
    assert any(before[0][:4]), before


def test_connection_of_a_program_breaks_if_we_die_just_after_we_accepted_it():
    if sys.platform == "darwin":
        return  # it doesn't pass the setting on to the connections it accepts
    door = Door(0, Target("somewhere", 80))
    door.open()
    with socket.create_connection((LOCAL, door.port), 10) as sock:
        door.sock.accept()[0].close()  # as the system does when a process ends
        assert is_reset(sock)


def test_all_addresses_of_a_target_are_tried():
    s, nobody = Service(echo), Unreachable()
    addresses = [(99, socket.SOCK_STREAM, 0, "", None)]  # an address family that we don't have
    addresses += [(socket.AF_INET, socket.SOCK_STREAM, 0, "", t) for t in (nobody.target, s.target)]
    with mock.patch.object(socket, "getaddrinfo", lambda *_, **__: addresses):
        with forward_module._connect(Target("somewhere", 80), 5) as sock:
            assert sock.getpeername() == s.target and sock.gettimeout() == 5
        addresses.pop()
        raises(ConnectionRefusedError, forward_module._connect, Target("somewhere", 80), 5)
        addresses.clear()
        assert "no address" in str(raises(OSError, forward_module._connect, Target("a", 80), 5))


def test_connection_that_breaks_while_we_connect_to_the_service_never_looks_complete():
    seen, connecting, broken = [], threading.Event(), threading.Event()
    s = Service(lambda sock: seen.append(is_reset(sock)))
    door = Door(0, s.target)

    def connect_slowly(target, timeout, real=forward_module._connect):
        sock = real(target, timeout)
        connecting.set()
        broken.wait(5)
        return sock

    a = Forwarding([door], [str(s.target)])
    with mock.patch.object(forward_module, "_connect", connect_slowly):
        sock = socket.create_connection((LOCAL, door.port), 10)
        sock.sendall(b"part")
        assert connecting.wait(5)
        reset(sock)
        time.sleep(0.5)  # until both sides know
        broken.set()
        wait_for(lambda: seen)
    assert seen == [True] and not a.errors


def test_service_that_breaks_off_after_its_end_is_noticed_by_an_idle_program():
    """Nothing is read from the stream any more then."""
    closed = threading.Event()

    def ends_first(sock):
        sock.shutdown(socket.SHUT_WR)
        closed.wait(5)
        reset(sock)
    s = Service(ends_first)
    door = Door(0, s.target)
    Forwarding([door], [str(s.target)])
    with socket.create_connection((LOCAL, door.port), 10) as sock:
        assert sock.recv(1) == b""
        closed.set()

        def broken():
            try:
                sock.send(b"x")
                return False
            except OSError:
                return True
        wait_for(broken)


def test_reset_that_only_the_sending_thread_hears_of():
    """The system reports a reset once. The thread that receives then gets b"", like at a
    proper end."""
    class Socket:
        """What Linux does, with the worst timing."""
        reported = threading.Event()

        def send(self, data):
            self.reported.set()
            time.sleep(0.3)  # the other thread goes first
            raise ConnectionResetError(errno.ECONNRESET, "reset")

        def recv(self, n):
            self.reported.wait(5)
            return b""

        def getpeername(self):
            raise OSError(errno.ENOTCONN, "not connected")

        def setsockopt(self, *_): pass
        settimeout = shutdown = setsockopt

    a, b = pair()
    near, far = Mux(a), Mux(b)
    s = near.open(b"x")
    t = far.accept(timeout=5)
    t.confirm()
    t.send(b"data")
    raises(OSError, _relay, Socket(), s)
    raises(StreamError, t.recv, timeout=5)


def test_end_followed_by_a_reset_is_an_end():
    """The same signs as above, but no error that somebody else got: for example a server
    that ends its answer and then closes without having read all of the request."""
    class Socket:
        left = [b"answer", b""]

        def recv(self, n):
            return self.left.pop(0)

        def getpeername(self):
            raise OSError(errno.ENOTCONN, "not connected")

        def send(self, data):
            raise BrokenPipeError(errno.EPIPE, "broken pipe")

        def setsockopt(self, *_): pass
        settimeout = shutdown = setsockopt

    a, b = pair()
    near, far = Mux(a), Mux(b)
    s = near.open(b"x")
    t = far.accept(timeout=5)
    t.confirm()
    relay = start(lambda: raises(OSError, _relay, Socket(), s))
    assert t.recv(timeout=5) == b"answer"
    assert t.recv(timeout=5) == b""
    t.send(b"more of the request")
    relay.join(5)
    assert not relay.is_alive()


def test_answer_is_passed_on_although_sending_has_failed(
        size=250_000, op=0.0, **kw):  # more than is sent at once

    class Socket:
        failed = threading.Event()
        left = [rand_bytes(size)]

        def send(self, data):
            self.failed.set()
            raise ConnectionResetError(errno.ECONNRESET, "reset")

        def recv(self, n):
            self.failed.wait(5)
            if not self.left:
                raise ConnectionResetError(errno.ECONNRESET, "reset")
            time.sleep(0.1)  # the other thread goes first
            return self.left.pop()

        def setsockopt(self, *_): pass
        settimeout = shutdown = setsockopt

    slot = SharedSlot()
    a, b = connect(Slot(slot, op), Slot(slot, op), **kw)
    near, far = Mux(a), Mux(b)
    s = near.open(b"x")
    t = far.accept(timeout=5)
    t.confirm()
    t.send(b"more of the request")
    relay = start(lambda: raises(OSError, _relay, Socket(), s))
    got = 0
    while got < size:
        got += len(t.recv(timeout=5))
    raises(StreamError, t.recv, timeout=5)
    relay.join(5)
    assert not relay.is_alive()


def test_passing_on_an_answer_may_take_long():
    """As long as it goes on"""
    with mock.patch.object(forward_module, "LAST_ANSWER_TIMEOUT", 1.5):
        test_answer_is_passed_on_although_sending_has_failed(800_000, op=0.1, mtu=64 * 1024)


def test_complete_answer_is_passed_on_although_our_end_cannot_be():
    size = 250_000  # more than is sent at once

    class Socket:
        failing, ended = threading.Event(), threading.Event()
        left = [b"", bytes(size)]

        def recv(self, n):
            self.failing.wait(5)
            return self.left.pop()

        def getpeername(self):  # called after the end
            self.ended.set()
            raise OSError(errno.ENOTCONN, "not connected")

        def shutdown(self, how):
            self.failing.set()
            self.ended.wait(5)
            time.sleep(0.05)  # the other thread goes on
            raise OSError(errno.ENOTCONN, "not connected")

        def setsockopt(self, *_): pass
        settimeout = setsockopt

    slot = SharedSlot()
    a, b = connect(Slot(slot, 0.05), Slot(slot, 0.05))  # slow, so that much is still queued
    near, far = Mux(a), Mux(b)
    s = near.open(b"x")
    t = far.accept(timeout=5)
    t.confirm()
    t.send_eof()
    relay = start(lambda: raises(OSError, _relay, Socket(), s))
    got = 0
    while data := t.recv(timeout=5):
        got += len(data)
    assert got == size
    relay.join(5)
    assert not relay.is_alive()


def answers(port, more=b""):
    """-> the lengths of the answers a program gets, also if the connection then breaks"""
    lengths = []
    for _ in range(15):
        with socket.create_connection((LOCAL, port), 10) as sock:
            sock.sendall(b"request")
            if more:
                time.sleep(0.02)
                with contextlib.suppress(OSError):
                    sock.sendall(more)
            got = 0
            with contextlib.suppress(OSError):
                while data := sock.recv(65536):
                    got += len(data)
            lengths.append(got)
    return lengths


def test_answer_from_a_service_that_does_not_want_the_whole_request():
    """The system resets the connection then, but the answer came before that."""
    if sys.platform == "win32":
        return  # drops what has arrived but hasn't been read, so it's lost without us too
    size = 50_000  # The system may drop what is over 64 KiB, also without us

    def answer(sock):
        with sock:
            sock.recv(1)
            sock.sendall(bytes(size))
    s = Service(answer)
    door = Door(0, s.target)
    Forwarding([door], [str(s.target)])
    for more in (b"", b"and more"):
        assert answers(s.port, more) == [size] * 15, "not even directly"
        got = answers(door.port, more)
        assert got == [size] * 15, (more, got)


def test_program_that_reads_late_gets_what_came_before_a_reset():
    """The system only takes a part of it for a program that isn't reading, less if it comes
    in small pieces, and we must not drop the rest."""
    if sys.platform == "win32":
        return  # drops it all in any case

    def check(size, piece):
        def answer(sock):
            sock.recv(100)
            for _ in range(size // piece):
                sock.sendall(bytes(piece))
                time.sleep(0.0005)
            time.sleep(0.3)  # until it has been read
            reset(sock)
        s = Service(answer)
        door = Door(0, s.target)
        Forwarding([door], [str(s.target)])
        with socket.create_connection((LOCAL, door.port), 10) as sock:
            sock.sendall(b"request")
            time.sleep(1.5)
            assert read_until_reset(sock) == size
    check(200_000, 1000)
    check(3_000_000, 100_000)  # too much to even hand it to the system before that


def test_end_that_takes_nothing_is_not_waited_for_twice():
    class Socket:
        def send(self, data):
            time.sleep(0.05)
            raise TimeoutError
        recv = send

        def setsockopt(self, *_): pass
        settimeout = shutdown = setsockopt

    a, b = pair()
    s = Mux(a).open(b"x")
    t = Mux(b).accept(timeout=5)
    t.send(b"data")
    with (mock.patch.object(forward_module, "LAST_ANSWER_TIMEOUT", 0.3),
          mock.patch.object(forward_module, "_wait_until_taken") as wait):
        relay = start(lambda: raises(StreamError, _relay, Socket(), s))
        time.sleep(0.2)
        assert relay.is_alive()
        t.reset("gone")
        relay.join(5)
        assert not relay.is_alive() and not wait.called


def read_until_reset(sock):
    """-> how many bytes came before that"""
    got = 0
    with contextlib.suppress(ConnectionResetError):
        while data := sock.recv(65536):
            got += len(data)
        raise AssertionError("looks like a proper end")
    return got


def test_what_came_before_a_reset_may_exceed_the_window():
    """The rest can only be sent once the peer has told us that there is room again."""
    if sys.platform == "win32":
        return  # drops it in any case
    size, results = 300_000, []  # more than mux.MIN_WINDOW

    def answer(sock):
        sock.recv(100)
        sock.sendall(bytes(size))
        time.sleep(0.2)  # until it has been read
        reset(sock)
    s = Service(answer)
    door = Door(0, s.target)
    Forwarding([door], [str(s.target)], op=0.05)
    with socket.create_connection((LOCAL, door.port), 10) as sock:
        sock.sendall(b"request")
        assert read_until_reset(sock) == size

    s = Service(lambda sock: results.append(read_until_reset(sock)))
    door = Door(0, s.target)
    Forwarding([door], [str(s.target)], op=0.05)
    with socket.create_connection((LOCAL, door.port), 10) as sock:
        sock.sendall(bytes(size))
        time.sleep(0.2)
        reset(sock)
    wait_for(lambda: results)
    assert results == [size]


def test_no_more_threads():
    s = Service(echo)
    door = Door(0, s.target)
    Forwarding([door], [str(s.target)])
    real = threading.Thread.start
    for name in ("serve_program", "serve_stream", "upload"):  # the threads for a connection
        def fail(self, name=name):
            if self._target.__name__ == name:
                raise RuntimeError(f"no thread for {name}")
            real(self)
        with mock.patch.object(threading.Thread, "start", fail):
            try:
                with socket.create_connection((LOCAL, door.port), 10) as sock:
                    assert is_reset(sock)
            except ConnectionResetError:
                pass  # already
            messages.wait_for(f"no thread for {name}")
    assert ask(door.port, b"still there") == b"still there"


def test_programs_are_refused_until_the_peer_is_there():
    """They may have given up by then, but their requests would still be carried out."""
    door = Door(0, Target(LOCAL, 1))
    # macOS lets them wait. If they give up, they do so before they are connected.
    refused = TimeoutError if sys.platform == "darwin" else ConnectionRefusedError
    raises(refused, socket.create_connection, (LOCAL, door.port), 5)
    Forwarding([door])
    with socket.create_connection((LOCAL, door.port), 10):
        pass


def test_program_that_waits_for_its_turn_sees_no_proper_end():
    s = Service(echo)
    door = Door(0, s.target)
    reset_on_close = []  # also if this process ends

    def note(sock, on):
        with contextlib.suppress(OSError):  # not connected yet, to a service
            reset_on_close.append(sock.getpeername()[1])
        real(sock, on)
    real = forward_module._reset_on_close
    with (mock.patch.object(forward_module, "MAX_STREAMS", 1),
          mock.patch.object(forward_module, "_reset_on_close", note)):
        Forwarding([door], [str(s.target)])
        with socket.create_connection((LOCAL, door.port), 10) as first:
            first.sendall(b"x")
            assert first.recv(1) == b"x"
            with socket.create_connection((LOCAL, door.port), 10) as second:
                wait_for(lambda: second.getsockname()[1] in reset_on_close)


def test_peer_cannot_make_us_open_too_many_connections():
    """By dropping streams that we are still connecting."""
    a, b = pair()
    connecting, proceed = [], threading.Event()

    def slow_connect(target, timeout):
        if target.host == "slow":  # not from another test
            connecting.append(target.port)
            proceed.wait(10)
        raise ConnectionRefusedError(errno.ECONNREFUSED, "refused")
    with (mock.patch.object(forward_module, "MAX_STREAMS", 1),
          mock.patch.object(forward_module, "_connect", slow_connect)):
        start(forward, b, [], AllowList(everything=True))
        mux = Mux(a)
        first = mux.open(b"slow:1")
        wait_for(lambda: connecting)
        first.reset("changed my mind")
        mux.open(b"slow:2")
        time.sleep(0.5)
        assert connecting == [1]
        proceed.set()
        wait_for(lambda: connecting == [1, 2])


def test_lost_peer_is_noticed_while_all_connections_are_in_use():
    a, b = pair()
    connecting, proceed, ended = [], threading.Event(), threading.Event()

    def slow_connect(target, timeout):
        connecting.append(target.port)
        proceed.wait(10)
        raise ConnectionRefusedError(errno.ECONNREFUSED, "refused")

    def serve():
        with contextlib.suppress(ConnectionError):
            forward(b, [], AllowList(everything=True))
        ended.set()
    with (mock.patch.object(forward_module, "MAX_STREAMS", 1),
          mock.patch.object(forward_module, "_connect", slow_connect)):
        start(serve)
        mux = Mux(a)
        mux.open(b"slow:1"), mux.open(b"slow:2")
        wait_for(lambda: connecting)
        time.sleep(0.1)  # until the second one waits
        mux.abort("gone")
        assert ended.wait(3)
        assert connecting == [1]
        proceed.set()


def test_connections_that_have_ended_make_room_for_others():
    s = Service(echo)
    with mock.patch.object(forward_module, "MAX_STREAMS", 1):
        door = Door(0, s.target)
        Forwarding([door], [str(s.target)])
        for i in range(3):
            assert ask(door.port, b"%d" % i) == b"%d" % i


def test_slow_reader_gets_everything():
    """Closing resets the connection by default, which would throw away what is still
    under way."""
    data = rand_bytes(3_000_000)

    def answer(sock):
        with sock:
            sock.sendall(data)
    for half_close in (True, False):
        s = Service(lambda sock: (read_all(sock), answer(sock)) if half_close else answer(sock))
        door = Door(0, s.target)
        Forwarding([door], [str(s.target)])
        with socket.create_connection((LOCAL, door.port), 10) as sock:
            if half_close:
                sock.shutdown(socket.SHUT_WR)
            else:
                time.sleep(0.5)
                sock.shutdown(socket.SHUT_WR)  # after the end of the answer was sent
            time.sleep(0.5)
            got = b""
            while more := sock.recv(65536):
                got += more
                time.sleep(0.005)
            assert got == data, len(got)


@mock.patch.object(forward_module, "LAST_ANSWER_TIMEOUT", 0.2)
def test_reset_reaches_an_end_that_is_not_reading():
    """Our thread is stuck sending to it then."""
    # the service: nobody reads its echo, and so it stops reading
    broken = threading.Event()

    def stubborn(sock):
        try:
            while data := sock.recv(65536):
                sock.sendall(data)
        except OSError:
            broken.set()
    s = Service(stubborn)
    door = Door(0, s.target)
    Forwarding([door], [str(s.target)])
    sock = socket.create_connection((LOCAL, door.port), 10)
    sock.settimeout(0.5)
    with contextlib.suppress(TimeoutError):
        while True:
            sock.send(bytes(65536))
    reset(sock)
    assert broken.wait(5)

    # ... and a program that only writes, with unread output
    def floods(sock):
        with contextlib.suppress(TimeoutError):
            sock.settimeout(0.5)
            while True:
                sock.send(bytes(65536))
        reset(sock)
    s = Service(floods)
    door = Door(0, s.target)
    Forwarding([door], [str(s.target)])
    with socket.create_connection((LOCAL, door.port), 10) as sock:
        def is_broken():
            try:
                sock.send(b"x")
                return False
            except OSError:
                return True
        wait_for(is_broken, 10)


def test_lost_peer_breaks_all_connections():
    s = Service(echo)
    door = Door(0, s.target)
    f = Forwarding([door], [str(s.target)])
    with socket.create_connection((LOCAL, door.port), 10) as sock:
        sock.sendall(b"hello")
        assert sock.recv(5) == b"hello"
        f.b.abort("gone")
        assert is_reset(sock)
    wait_for(lambda: "a" in f.errors)
    assert "gone" in f.errors["a"]


def test_invalid_target_from_the_peer_is_not_shown():
    a, b = pair()
    start(lambda: forward(b, [], AllowList(everything=True)))
    m = Mux(a)
    for target in (b"\x1b[31mred:80", b"[::1%\x1b[31m\n]:80", b"nothing", b"",
                   b"\xff:1", b"a b:80", b"h:0", b"x" * 999):
        e = raises(ConnectionError, m.open(target).wait_opened, timeout=5)
        assert str(e) == "invalid target", target
    e = raises(ConnectionError, m.open(b"a..b:80").wait_opened, timeout=20)
    assert e.code in (socks.HOST_UNREACHABLE, socks.FAILED)


# -- what is allowed ---------------------------------------------------------------
def test_patterns():
    for pattern, yes, no in (
        ("localhost:80", ["localhost:80", "LocalHost:80"],
         ["localhost:8080", "localhost:8", "127.0.0.1:80", "[::1]:80", "xlocalhost:80",
          "localhost.x:80", "localhost.:80"]),
        ("localhost:*", ["localhost:1", "localhost:65535"], ["127.0.0.1:80", "a.localhost:80"]),
        ("*:443", ["a:443", "10.0.0.1:443", "localhost:443", "[::1]:443"], ["a:80", "a:4430"]),
        ("*.Corp.example:443", ["a.corp.example:443", "a.b.CORP.example:443"],
         ["corp.example:443", "xcorp.example:443", "a.corp.example:80",
          "a.corp.example.org:443", "a.corp.example.:443"]),
        ("*.3.4:80", ["x.3.4:80"], ["[::ffff:1.2.3.4]:80"]),
        ("*:*", ["a:1", "[::1]:2"], []),
        # composed or not, as typed on another system
        ("*.mu\u0308nchen.example:443", ["a.m\xfcnchen.example:443", "a.MU\u0308NCHEN.example:443"],
         ["m\xfcnchen.example:443", "a.munchen.example:443"]),
        ("*.m\xfcnchen.example:443", ["a.mu\u0308nchen.example:443"], []),
        ("[0:0::1]:80", ["[::1]:80", "[0:0:0:0:0:0:0:1]:80"], ["[::2]:80", "localhost:80"]),
    ):
        rule = AllowList([pattern])
        for t in yes:
            assert rule.permits(Target.parse(t)), (pattern, t)
        for t in no:
            assert not rule.permits(Target.parse(t)), (pattern, t)
    assert not AllowList().permits(Target("localhost", 80))
    assert AllowList(everything=True).permits(Target("x", 1))
    both = AllowList(["a:1", "b:2"])
    assert both.permits(Target("b", 2)) and not both.permits(Target("a", 2))
    assert AllowList(["*:*"]).everything and not AllowList(["*:1", "a:*"]).everything


def test_invalid_patterns_and_targets():
    for text in ("", "a", ":80", "a:", "a:0", "a:65536", "a:-1", "a:1-2", "a:http", "a:٣",
                 "a b:80", "a/b:80", ".a:80", "::1:80", "[::1:80", "[a]:80", "[]:80",
                 "a%x:80", "a\n:80", "a:" + "9" * 5000, "a:000080",
                 # an address that ends like a name in an allowed domain, or worse
                 "[::1%x.corp.example]:80", "[::1%\x1b[31m]:80",
                 "\uff1a\uff1a1\uff051.corp.example:80", "x" * 256 + ":80",
                 "a*:80", "*a:80", "a.*:80", "a.*.b:80", "**:80", "*.:80", "*.*:80",
                 "*.*.a:80", "*..a:80", "*.[::1]:80", "a:8*"):
        raises(ValueError, AllowList, [text])
        raises(ValueError, Target.parse, text)
    raises(ValueError, Target.parse, "*:80")
    raises(ValueError, Target.parse, "a:*")
    assert Target.parse("[::1]:80") == ("::1", 80) and str(Target("::1", 80)) == "[::1]:80"


# -- SOCKS ---------------------------------------------------------------------------
def socks_connect(port, address, command=1, greeting=b"\5\1\0"):
    """-> socket, and the code of the reply"""
    s = socket.create_connection((LOCAL, port), 10)
    s.sendall(greeting)
    assert s.recv(2) == b"\5\0"
    s.sendall(bytes([5, command, 0]) + address)
    reply = s.recv(10)
    assert len(reply) == 10 and reply[:1] == b"\5" and reply[2:] == b"\0\1" + bytes(6), reply
    return s, reply[1]


def by_name(host, port):
    return b"\3" + bytes([len(host)]) + host.encode() + struct.pack(">H", port)


def by_address(host, port):
    ip = ipaddress.ip_address(host)
    return (b"\1" if ip.version == 4 else b"\4") + ip.packed + struct.pack(">H", port)


def test_socks():
    s = Service(upper)
    door = Door(0)
    Forwarding([door], [f"localhost:{s.port}", f"{LOCAL}:{s.port}"])
    for address in (by_name("localhost", s.port), by_address(LOCAL, s.port)):
        sock, code = socks_connect(door.port, address, greeting=b"\5\2\2\0")
        with sock:
            assert code == socks.SUCCEEDED
            sock.sendall(b"question")
            sock.shutdown(socket.SHUT_WR)
            assert read_all(sock) == b"QUESTION"


def test_socks_program_that_gives_up_while_we_connect_never_looks_complete():
    for early in (b"", b"a part"):
        seen, connecting, gone = [], threading.Event(), threading.Event()
        s = Service(lambda sock, seen=seen: seen.append(is_reset(sock)))
        door = Door(0)
        Forwarding([door], [str(s.target)])

        def connect_slowly(target, timeout, connecting=connecting, gone=gone,
                           real=forward_module._connect):
            connecting.set()
            gone.wait(5)
            return real(target, timeout)
        with mock.patch.object(forward_module, "_connect", connect_slowly):
            with socket.create_connection((LOCAL, door.port), 10) as sock:
                sock.sendall(b"\5\1\0" + bytes([5, 1, 0]) + by_address(LOCAL, s.port) + early)
                assert connecting.wait(5) and sock.recv(2) == b"\5\0"
            time.sleep(0.1)  # until our side has heard of it
            gone.set()
            wait_for(lambda seen=seen: seen)
        assert seen == [True], early


def test_connection_of_a_socks_program_breaks_if_we_die_just_after_our_answer():
    s = Service(echo)
    door = Door(0)
    Forwarding([door], [str(s.target)])
    answered = threading.Event()

    def die(*_):
        answered.wait(5)  # until it has been read: on Windows, a reset drops it
        raise OSError("as if we died")
    with mock.patch.object(forward_module, "_relay", die):
        sock, code = socks_connect(door.port, by_address(LOCAL, s.port))
        answered.set()
        with sock:
            assert code == socks.SUCCEEDED and is_reset(sock)


def test_socks_program_may_send_and_end_that_before_our_answer():
    s = Service(upper)
    door = Door(0)
    Forwarding([door], [str(s.target)])
    for question in (b"question", b""):
        with socket.create_connection((LOCAL, door.port), 10) as sock:
            sock.sendall(b"\5\1\0" + bytes([5, 1, 0]) + by_address(LOCAL, s.port) + question)
            sock.shutdown(socket.SHUT_WR)
            answer = read_all(sock)
            assert answer[2:4] == b"\5\0" and answer[12:] == question.upper(), answer


def test_socks_failures():
    s, nobody = Service(echo), Unreachable()
    door = Door(0)
    Forwarding([door], [str(nobody.target), "*.invalid:80"])
    for address, command, expected in (
        (by_address(LOCAL, s.port), 1, socks.NOT_ALLOWED),
        (by_address("::1", s.port), 1, socks.NOT_ALLOWED),
        (by_address(*nobody.target), 1, socks.REFUSED),
        (by_name("a..invalid", 80), 1, socks.HOST_UNREACHABLE),
        (by_name("bad name", 80), 1, socks.FAILED),
        (by_name("a", 0), 1, socks.FAILED),
        (b"\3\1\xff\0\x50", 1, socks.FAILED),
        (by_address(LOCAL, s.port), 2, socks.BAD_COMMAND),   # BIND
        (by_address(LOCAL, s.port), 3, socks.BAD_COMMAND),   # UDP ASSOCIATE
        (b"\7", 1, socks.BAD_ADDRESS),
    ):
        sock, code = socks_connect(door.port, address, command)
        with sock:
            assert code == expected, (address, code)
            assert sock.recv(1) == b""


def test_program_that_hangs_up_during_the_handshake():
    request = b"\5\1\0\5\1\0" + by_name("host", 80)
    for n in range(len(request) + 1):
        ours, program = socket.socketpair()
        with ours:
            with program:
                program.sendall(request[:n])
                program.shutdown(socket.SHUT_WR)
                if n == len(request):
                    assert socks.read_request(ours) == ("host", 80)
                else:
                    raises(socks.SocksError, socks.read_request, ours)


def test_refusal_reaches_a_program_that_already_sends():
    door = Door(0)
    Forwarding([door])
    with socket.create_connection((LOCAL, door.port), 10) as sock:
        sock.sendall(b"\5\1\0\5\1\0" + by_address(LOCAL, 80) + b"early data" * 1000)
        time.sleep(0.3)
        sock.shutdown(socket.SHUT_WR)
        assert read_all(sock)[:4] == bytes([5, 0, 5, socks.NOT_ALLOWED])


def test_socks_reply_if_no_stream_can_be_opened():
    door = Door(0)
    f = Forwarding([door], everything=True)
    f.b.abort("gone")
    wait_for(lambda: "a" in f.errors)
    sock, code = socks_connect(door.port, by_address(LOCAL, 80))
    sock.close()
    assert code == socks.FAILED


def test_programs_that_speak_something_else():
    s = Service(echo)
    door = Door(0)
    Forwarding([door], [str(s.target)])
    for says, answer in ((b"\4\1\0\x50\x7f\0\0\1\0", b""), (b"GET / HTTP/1.1\r\n\r\n", b""),
                         (b"\5\1\2", b"\5\xff"), (b"\5", b"")):
        with socket.create_connection((LOCAL, door.port), 10) as sock:
            sock.sendall(says)
            with contextlib.suppress(OSError):  # reset, as we don't read all it says
                sock.shutdown(socket.SHUT_WR)
                assert read_all(sock) == answer, says
    sock, code = socks_connect(door.port, by_address(LOCAL, s.port))
    sock.close()
    assert code == socks.SUCCEEDED  # still there


if __name__ == "__main__":
    main(globals())
