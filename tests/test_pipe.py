"""`pipe` on its own, between in-memory files and operating system pipes."""
import io
import os
import threading
import time

from _util import main, pair, raises, wait_for

from clipstream.pipe import pipe
from clipstream.stream import ConnectionError


class Out(io.BytesIO):
    """Keeps its contents when closed."""
    ended = False

    def close(self):
        self.ended = True


class Blocked:
    """A source nobody writes to, like an idle terminal."""

    def read(self, size):
        threading.Event().wait()


class Failing:
    def __init__(self, error):
        self.error = error

    def read(self, size):
        raise self.error

    write = read

    def close(self):
        pass


class Hesitant(Out):
    """Non-blocking: every other call finds it not ready. Takes 3 bytes a time."""
    ready = True

    def read(self, size):
        self.ready = not self.ready
        return super().read(3) if self.ready else None

    def write(self, data):
        self.ready = not self.ready
        return super().write(data[:3]) if self.ready else None


def start(*args, **kw):
    """Run `pipe` in a thread -> function that waits for it and returns its error."""
    errors = []

    def run():
        try:
            pipe(*args, **kw)
        except BaseException as e:
            errors.append(e)
    t = threading.Thread(target=run, daemon=True)
    t.start()

    def wait(timeout=5):
        t.join(timeout)
        assert not t.is_alive(), "hung"
        return errors[0] if errors else None
    return wait


def test_answer_after_the_end_of_the_question():
    a, b = pair()
    r, w = os.pipe()
    sink = open(w, "wb", buffering=0)
    received = []

    class Program(io.RawIOBase):
        """Like `sort`: answers once it has seen all of its input."""
        def writable(self): return True

        def write(self, data):
            received.append(bytes(data))
            return len(data)

        def close(self):
            if not sink.closed:
                sink.write(b"".join(received).upper())
                sink.close()

    out = Out()
    with open(r, "rb", buffering=0) as source:
        peer = start(b, source, Program())
        pipe(a, io.BytesIO(b"question"), out)
        assert peer() is None
    assert out.getvalue() == b"QUESTION" and out.ended


def test_peers_end_ends_a_source_that_never_does():
    a, b = pair()
    out = Out()
    listener = start(b, Blocked(), out, until_peer_ends=True)
    pipe(a, io.BytesIO(b"x" * 5000), Out())
    assert listener() is None and out.getvalue() == b"x" * 5000


def test_files_that_are_not_ready():
    for source, out in ((Hesitant(b"hello world"), Out()),
                        (io.BytesIO(b"hello world"), Hesitant())):
        a, b = pair()
        peer = start(b, io.BytesIO(), out)
        pipe(a, source, Out())
        assert peer() is None and out.getvalue() == b"hello world"


def test_what_was_read_from_a_terminal_is_delivered():
    """... even if the peer's stream ends while we wait for room to send it."""
    class Pasted(Blocked):
        left = [b"x" * 300_000]

        def read(self, size):
            return self.left.pop() if self.left else super().read(size)

    a, b = pair(mtu=4096, recv_buffer=20_000)
    done = start(a, Pasted(), Out(), until_peer_ends=True)
    wait_for(lambda: a.bytes_acked)
    b.send_eof()
    time.sleep(0.3)
    got = b""
    while data := b.recv(timeout=5):
        got += data
    assert done() is None and len(got) == 300_000, len(got)


def test_local_failure_is_raised_and_reaches_the_peer():
    for source, sink in ((Failing(OSError("bad disk")), Out()),
                         (Blocked(), Failing(OSError("bad disk")))):
        a, b = pair()
        out = Out()
        peer = start(b, io.BytesIO(b"data"), out)
        e = raises(OSError, pipe, a, source, sink)
        assert str(e) == "bad disk"
        assert "bad disk" in str(peer())


def test_lost_peer_is_noticed_while_our_source_is_blocked():
    a, b = pair()
    b.send_eof()              # nothing left to read here, so only waiting ...
    done = start(a, Blocked(), Out())
    time.sleep(0.3)
    assert a.bytes_acked == 0
    b.abort("gone")           # ... for our own end can tell. Nothing is undelivered
    assert isinstance(done(), ConnectionError)  # yet, but our stream isn't complete


if __name__ == "__main__":
    main(globals())
