"""The clipboard of a Wayland compositor, with a stand-in for that."""
import contextlib
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import warnings
from unittest import mock

from _util import main, one_way, raises, rand_bytes, wait_for

if sys.platform != "linux":
    print("ok    skipped: only for Linux")
    sys.exit()

from _compositor import EXT, FIRST_OFFER, WLR, Compositor

from clipstream import clipboard as cb, wayland
from clipstream.transport import TransportBusy, TransportError

HERE = os.path.dirname(os.path.abspath(__file__))


@contextlib.contextmanager
def compositor(*args):
    with tempfile.TemporaryDirectory() as folder:
        c = Compositor(folder, *args)
        # Without X11, or it might fall back to the real clipboard.
        env = {"XDG_RUNTIME_DIR": folder, "WAYLAND_DISPLAY": "wayland", "DISPLAY": ""}
        with mock.patch.dict(os.environ, env):
            yield c


def _offers(client):
    """How many the compositor still has to keep for it."""
    return sum(i >= FIRST_OFFER for i in list(client.objects))


def _open_files():
    for fd in os.listdir("/proc/self/fd"):
        with contextlib.suppress(OSError):
            yield os.readlink(f"/proc/self/fd/{fd}")


def test_copy_and_paste():
    for interfaces in (("wl_seat", EXT), (WLR, "other", "wl_seat"), ("wl_seat", WLR, EXT)):
        with compositor(interfaces) as c:
            a, b = cb.WaylandBackend(), cb.WaylandBackend()
            assert a.read() == b"" and a.poll == cb.FAST_POLL  # nothing there yet
            for text in (b"one", b"two", b"", b"x" * 3_000_000):
                before = a.token(), b.token()
                a.write(text)
                assert a.token() != before[0], "it includes our own"
                wait_for(lambda: b.token() != before[1])
                seen = a.token(), b.token()
                assert a.read() == b.read() == text
                assert b.read(2) == b.read(2) == text[:2]  # always from the beginning
                assert b.read(len(text) + 1) == text
                assert b.read(200_001) == text[:200_001]  # more than a pipe holds
                for kind in wayland.TEXT:
                    with c.paste(kind) as pipe:
                        assert pipe.read() == text
                assert (a.token(), b.token()) == seen


def test_what_others_copy():
    with compositor() as c:
        c.copy(b"before")
        s = wayland.Session()
        assert s.read(None) == b"before"
        for types, best in ((["text/html", "STRING", "UTF8_STRING"], b"UTF8_STRING"),
                            (["TEXT", "text/plain"], b"text/plain"), (["image/png"], b"")):
            c.copy(lambda kind, fd: (os.write(fd, kind.encode()), os.close(fd)), types)
            s._sync()
            assert s.read(None) == best
        c.copy(b"text")
        s._sync()
        changes = s.changes
        c.primary(["text/plain"])  # selected with the mouse, not copied
        s._sync()
        assert (s.changes, s.read(None)) == (changes, b"text")
        wait_for(lambda: _offers(c.clients[0]) == 1)  # so it can forget that
        c.copy(None)
        s._sync()
        assert s.changes == changes + 1 and s.read(None) == b""


def test_nothing_piles_up():
    with compositor() as c:
        a, b = wayland.Session(), wayland.Session()
        for i in range(300):
            s = (a, b)[i % 3 == 0]
            s.write(b"%d" % i)
            assert s.read(None) == b"%d" % i
        fds = len(os.listdir("/proc/self/fd"))
        a._sync(), b._sync()
        a.write(b"last"), b._sync()
        for s, client in zip((a, b), c.clients, strict=True):
            assert client.highest < 15
            wait_for(lambda: _offers(client) == 1)
            wait_for(lambda: len(s._offers) == 1 and len(s._sources) == (s is a))
        assert len(os.listdir("/proc/self/fd")) <= fds
        a.close(), b.close()


def test_slow_and_impatient_readers():
    """They must not hold up others, nor get anything else than they have asked for."""
    big = rand_bytes(2_000_000)
    with compositor() as c:
        s = wayland.Session()
        s.write(big)
        slow, impatient = c.paste(), c.paste()
        assert slow.read(10) == big[:10] and impatient.read(1) == big[:1]
        impatient.close()
        assert s._pastes and not any(os.get_inheritable(fd) for fd in s._pastes)
        s.write(b"next")
        with c.paste() as pipe:
            assert pipe.read() == s.read(None) == b"next"
        with slow:
            assert slow.read() == big[10:]


def test_replaced_while_reading():
    with compositor() as c:
        s = wayland.Session()

        def replace(_, fd):
            os.close(fd)  # as when the program is told that it need not answer any more
            c.copy(b"new")
        c.copy(replace)
        s._sync()
        assert s.read(None) is None  # we don't know. It isn't b"", which says it's no text
        assert s.read(None) == b"new"


def test_nobody_answers():
    with compositor() as c, mock.patch.object(wayland, "TIMEOUT", 0.2):
        s = wayland.Session()
        time.sleep(0.5)             # we don't give up only as nothing happens
        c.copy(b"at last")
        wait_for(lambda: s.changes == 2)
        pipes = []
        c.copy(lambda _, fd: pipes.append(fd))
        s._sync()
        t0 = time.monotonic()
        assert "has copied did not respond" in str(raises(TransportBusy, s.read, None))
        assert time.monotonic() - t0 < 0.9 and not s.broken
        raises(BrokenPipeError, os.write, pipes[0], b"late")  # we aren't waiting any more

        def slowly():
            wait_for(lambda: len(pipes) == 2)
            os.write(pipes[1], b"ab")
        t = threading.Thread(target=slowly)
        t.start()
        assert s.read(2) == b"ab"  # it need not end for that
        t.join()
        c.copy(lambda _, fd: pipes.append(fd) or os.write(fd, b"part"))
        s._sync()
        raises(TransportBusy, s.read, 10)  # it hangs halfway
        c.silent = True
        assert "did not respond" in str(raises(TransportBusy, s.write, b"x"))
        assert "did not respond" in str(raises(TransportError, wayland.Session))


def test_no_such_protocol():
    for interfaces in ((), ("wl_seat",), (EXT,)):
        with compositor(interfaces) as c:
            threads = threading.active_count()
            assert "no protocol" in str(raises(TransportError, wayland.Session))
            wait_for(lambda: not c.clients)  # it has hung up
            wait_for(lambda: threading.active_count() <= threads)
    for env in ({"WAYLAND_DISPLAY": "/nonexistent"}, {"WAYLAND_DISPLAY": "nonexistent"}, {}):
        with mock.patch.dict(os.environ, env, clear=True):
            assert "no Wayland compositor" in str(raises(TransportError, wayland.Session))


def test_compositor_restarts():
    with tempfile.TemporaryDirectory() as folder, \
            mock.patch.dict(os.environ, WAYLAND_DISPLAY=os.path.join(folder, "wayland")):
        c = Compositor(folder)
        b = cb.WaylandBackend()
        b.write(b"old")
        token = b.token()
        c.stop()
        wait_for(lambda: b._session.broken)
        assert "closed the connection" in b._session.broken
        for call in (b.read, b.token, lambda: b.write(b"x")):
            raises(TransportBusy, call)  # it may come back
        c = Compositor(folder)
        assert b.token() != token and b.read() == b"old"  # nobody else would have kept that
        c.stop()
        wait_for(lambda: b._session.broken)
        c = Compositor(folder)
        c.copy(b"theirs")
        assert b.read() == b"theirs"
        b.write(b"new")
        assert b.read() == b"new"
        # If it can't be copied again yet, try later, and don't pass over it at the end.
        c.stop()
        wait_for(lambda: b._session.broken)
        c = Compositor(folder)
        threads = threading.active_count()
        with mock.patch.object(wayland.Session, "write", side_effect=TransportBusy):
            raises(TransportBusy, b.token)
        wait_for(lambda: threading.active_count() <= threads)
        assert "no longer" in str(raises(TransportError, b.close))


def test_errors_of_the_protocol():
    for event, why in ((lambda s: (1, 0, 5, 3, "that was wrong"), "that was wrong"),
                       (lambda s: (s._device, 2), "the seat is gone")):
        with compositor() as c:
            s = wayland.Session()
            c.clients[0].send(*event(s))
            wait_for(lambda: s.broken)
            assert s.broken == why
            assert why in str(raises(TransportBusy, s.write, b"x"))
    with compositor() as c:
        s = wayland.Session()
        c.clients[0].send(77, 0, "an object we don't know")
        named = wayland.message(wayland.REGISTRY, 0, 1, "xxx", 1)
        c.clients[0].sock.sendall(named.replace(b"xxx", b"\xff\xff\xff"))  # not UTF-8
        s.write(b"fine")
        c.clients[0].sock.sendall(bytes(8))  # a size of 0, or we would go round in circles
        wait_for(lambda: s.broken)


def test_requests_that_cannot_be_sent():
    with compositor() as c:
        c.copy(b"text")
        s = wayland.Session()
        s._end_thread()             # it would be confused by what follows
        real, s._sock = s._sock, mock.Mock()
        for why in ("first", "second"):
            s._sock.sendall.side_effect = OSError(why)
            assert "compositor: first" in str(raises(TransportBusy, s.write, b"x"))
            assert s.broken == "first"  # so that we connect again
        assert "first" in str(raises(TransportBusy, s.read, None))
        s.broken = None
        source, sink = os.pipe()
        ours = os.readlink(f"/proc/self/fd/{sink}")  # other threads may open files as well
        assert ours in _open_files()
        with (mock.patch.object(s, "_send", side_effect=TransportBusy),
              mock.patch.object(os, "pipe", return_value=(source, sink))):
            raises(TransportBusy, s.read, None)
        assert ours not in _open_files()
        s._sock = real


def test_all_hear_of_a_request_that_cannot_be_sent():
    with compositor() as c:
        s = wayland.Session()
        c.silent = True
        seen = []
        t = threading.Thread(target=lambda: seen.append(raises(TransportBusy, s._sync)))
        t.start()
        wait_for(lambda: s._syncs)
        s._end_thread()             # which might hear of it first
        with mock.patch.object(s, "_sock") as sock:
            sock.sendall.side_effect = OSError("gone")
            raises(TransportBusy, s.write, b"x")
            t.join(2)
        assert "gone" in str(seen)


def test_a_mistake_of_ours():
    """Then we must not wait for a thread that is no longer there."""
    with compositor(), mock.patch.object(threading, "excepthook") as shown:
        s = wayland.Session()
        with mock.patch.object(s, "_on_event", side_effect=KeyError):
            assert "internal error" in str(raises(TransportBusy, s._sync))
        s._thread.join(5)
        assert shown.call_args.args[0].exc_type is KeyError


def test_full_pipe():
    with compositor():
        s = wayland.Session()
        s._end_thread()             # it would try too
        source, sink = os.pipe()
        os.set_blocking(sink, False)
        with contextlib.suppress(BlockingIOError):
            while True:
                os.write(sink, bytes(65536))
        left = {sink: memoryview(b"data")}
        with mock.patch.object(s, "_pastes", left):
            assert s._paste(sink) and left[sink] == b"data"  # to be tried again
        os.close(source), os.close(sink)


def test_messages_in_pieces():
    with compositor() as c:
        s = wayland.Session()
        with c.lock:                # or the end of its last answer could get in between
            c.silent = True
        t = threading.Thread(target=s._sync, daemon=True)
        t.start()
        wait_for(lambda: s._syncs)
        changes, sock = s.changes, c.clients[0].sock
        empty = wayland.message(s._device, wayland.DEVICE_SELECTION, 0)
        for size in (5, 10):        # part of the head, or all of it
            sock.sendall(empty[:size])
            time.sleep(0.05)
            assert s.changes == changes
            sock.sendall(empty[size:])
            changes += 1
            wait_for(lambda: s.changes == changes)
        # The pipe comes with the first piece.
        s._sources[99] = b"data"
        source, sink = os.pipe()
        send = wayland.message(99, wayland.SOURCE_SEND, "text/plain")
        socket.send_fds(sock, [send[:10]], [sink])
        time.sleep(0.05)
        sock.sendall(send[10:])
        os.close(sink)
        with open(source, "rb") as pipe:
            assert pipe.read() == b"data"
        # What is complete counts at once.
        sock.sendall(wayland.message(next(iter(s._syncs)), 0, 0) + empty[:10])
        t.join(2)
        assert not t.is_alive() and not s.broken


PATHS = f"import os, sys; sys.path[:0] = [{HERE!r}, {os.path.dirname(HERE)!r}]\n"


def _run(code):
    return subprocess.run([sys.executable, "-c", PATHS + code], stdin=subprocess.PIPE,
                          capture_output=True, timeout=20)


COPY = ("from clipstream.clipboard import get_backend\n"
        "b = get_backend(); b.write(b'x' * 1_000_000); print('done')\n")
CLOSE = "b.close()\n"
# Then it can't be left to the end of the program: see `Backend.close`.
NO_FORK_AT_EXIT = (3, 12) <= sys.version_info < (3, 12, 3)


def _left():
    """The processes that `COPY` has left behind. Only ours: this test may run twice at once."""
    ours = os.environ["XDG_RUNTIME_DIR"].encode()
    found = []
    for p in filter(str.isdigit, os.listdir("/proc")):
        with contextlib.suppress(OSError), open(f"/proc/{p}/environ", "rb") as fh:
            if ours in fh.read():
                found.append(int(p))
    return found


def test_what_we_copied_outlives_us():
    with compositor() as c:
        t0 = time.monotonic()
        out = _run("os.dup2(1, 3)\n" + COPY + CLOSE)  # until nobody has its output open
        assert out.returncode == 0 and not out.stderr and time.monotonic() - t0 < 10, out
        left = _left()
        assert len(left) == 1 and os.getsid(left[0]) != os.getsid(0)
        assert os.readlink(f"/proc/{left[0]}/cwd") == "/"
        fds = [os.readlink(f"/proc/{left[0]}/fd/{fd}") for fd in os.listdir(f"/proc/{left[0]}/fd")]
        assert fds.count("/dev/null") == 3 and len(fds) == 4 and "socket:" in "".join(fds), fds
        for _ in range(2):
            with c.paste() as pipe:
                assert pipe.read() == b"x" * 1_000_000
        slow = c.paste()
        c.copy(b"other")
        with slow:                  # whoever has asked in time still gets it
            assert slow.read() == b"x" * 1_000_000
        wait_for(lambda: not _left())

        # It can be stopped, though the CLI ignores signals at its end.
        _run("import signal; signal.signal(signal.SIGTERM, lambda *_: None)\n" + COPY + CLOSE)
        os.kill(_left()[0], signal.SIGTERM)
        wait_for(lambda: not _left())

        # It stays as long as it takes, also if nobody asks.
        _run("from clipstream import wayland; wayland.TIMEOUT = 0.1\n" + COPY + CLOSE)
        time.sleep(0.5)
        with c.paste() as pipe:
            assert len(pipe.read()) == 1_000_000
        with c.paste():             # but not for someone who asks and then doesn't read

            def others():
                c.copy(b"other")
                return not _left()
            wait_for(others)

        # There is no need to stay if something else has been copied since.
        _run(COPY + "from clipstream.wayland import Session; Session().write(b'newer')\n"
             "import time; time.sleep(0.2)\n" + CLOSE)
        assert not _left()

        # If nobody has closed it.
        out = _run(COPY)
        if NO_FORK_AT_EXIT:
            assert b"Call close() before" in out.stderr and not _left(), out
        else:
            assert not out.stderr and len(_left()) == 1, out
            c.copy(b"other")
            wait_for(lambda: not _left())


def test_paste_goes_on_after_the_end():
    """Also if something else has been copied meanwhile."""
    with compositor() as c:
        code = COPY + "print(flush=True); sys.stdin.read()\n" + CLOSE
        with subprocess.Popen([sys.executable, "-c", PATHS + code], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE) as p:
            assert p.stdout.readline() == b"done\n"
            with c.paste() as pipe:
                assert pipe.read(1) == b"x"
                c.copy(b"other")
                time.sleep(0.1)
                p.stdin.close()
                p.wait(10)
                assert len(pipe.read()) == 999_999


def test_closed_standard_files():
    """Then what we open gets their numbers."""
    for closed in ((0,), (1,), (2,), (0, 1, 2)):
        with compositor() as c:
            code = COPY.replace("; print('done')", "") + CLOSE
            subprocess.run([sys.executable, "-c", PATHS + code], check=True, timeout=20,
                           preexec_fn=lambda: [os.close(fd) for fd in closed])
            with c.paste() as pipe:
                assert len(pipe.read()) == 1_000_000, closed
            c.copy(b"other")
            wait_for(lambda: not _left())


def test_forked_process():
    """One that a program using us as a library makes."""
    with compositor() as c:
        b = cb.WaylandBackend()
        b.write(b"ours")
        session = b._session
        idle, stay = os.pipe()
        pids = []
        for use in (b.close, lambda: b.write(b"theirs") or b.close(), lambda: os.read(idle, 1)):
            with warnings.catch_warnings(action="ignore"):  # of what may go wrong with threads
                pid = os.fork()
            if pid == 0:
                os.close(stay)
                with contextlib.suppress(BaseException):
                    use()
                    os._exit(0)
                os._exit(1)
            pids.append(pid)
            if len(pids) < 3:
                t0 = time.monotonic()
                assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0
                assert time.monotonic() - t0 < 2
                wait_for(lambda: c.held)
                with c.paste() as pipe:
                    assert pipe.read() == (b"ours" if len(pids) == 1 else b"theirs")
            for text in (b"again", b"ours"):
                b.write(text)
                assert b.read() == text and b._session is session
        t0 = time.monotonic()
        b._session.close()
        assert time.monotonic() - t0 < 2  # though the last one has our files open
        os.close(stay)
        os.waitpid(pids[-1], 0)
        os.close(idle)


def test_fork_at_a_bad_moment():
    with compositor():
        b = cb.WaylandBackend()
        b.write(b"ours")
        source, sink = os.pipe()    # someone's paste
        b._session._pastes[sink] = memoryview(b"")
        idle, stay = os.pipe()
        with b._lock, warnings.catch_warnings(action="ignore"):  # as if another thread had it
            pid = os.fork()
            if pid == 0:
                os.close(stay)
                b.write(b"theirs")
                os.read(idle, 1)
                os._exit(0)
        wait_for(lambda: b._session.changes == 2)  # so it doesn't wait for the lock
        b.close()
        with open(source, "rb") as pipe:
            assert pipe.read() == b""  # nor does it keep this open
        os.close(stay)
        os.waitpid(pid, 0)
        os.close(idle)


def test_close():
    with compositor() as c:
        b = cb.WaylandBackend()
        session = b._session
        with mock.patch.object(os, "fork") as fork:
            b.close()
            assert not fork.called  # there is nothing to stay for
        assert "closed" in str(raises(TransportBusy, session.read, None))
        for text in (b"one", b"two"):
            b.write(text)
            session = b._session
            b.close(), b.close()
            if os.getpid() != 1:    # as it may be in a container
                raises(ChildProcessError, os.waitpid, -1, os.WNOHANG)  # we needn't wait for it
            with c.paste() as pipe:
                assert pipe.read() == text
            for call in (lambda: session.read(None), lambda: session.write(b"x")):
                raises(TransportBusy, call)
            assert b.read() == text  # it can be used again
        source, sink = os.pipe()
        b._session._fds.append(sink)  # received, but the event isn't complete
        b._exit()
        time.sleep(0.1)
        assert c.held               # it doesn't mind
        c.copy(b"other")
        with open(source, "rb") as pipe:
            assert pipe.read() == b""
        assert "ending" in str(raises(TransportBusy, b.write, b"x"))  # by a thread, say


def test_close_while_another_thread_waits():
    """It uses the clipboard again at once, as several connections may share it."""
    with compositor() as c:
        b = cb.WaylandBackend()
        c.silent = True
        seen = []
        t = threading.Thread(target=lambda s: seen.append(raises(TransportBusy, s.write, b"x")),
                             args=(b._session,), daemon=True)
        t.start()
        wait_for(lambda: b._session._syncs)
        b.close()
        t.join(2)
        assert "closed" in str(seen)


def test_close_while_another_thread_writes():
    """That must not end what we leave behind, as it has the same connection."""
    with compositor() as c:
        b = cb.WaylandBackend()
        b.write(b"last")
        session, real, seen = b._session, wayland.Session._leave_behind, []
        t = threading.Thread(target=lambda: seen.append(raises(TransportBusy, session.write, b"x")))

        def leave_behind(self):
            real(self)
            t.start()
            t.join(0.2)
        with (mock.patch.object(wayland.Session, "_leave_behind", leave_behind),
              warnings.catch_warnings(action="ignore")):
            b.close()
        t.join(5)
        assert "closed" in str(seen)
        with c.paste() as pipe:
            assert pipe.read() == b"last"
        c.copy(b"other")


def test_close_after_the_compositor_has_gone():
    for text in (b"x", None):
        with compositor() as c:
            b = cb.WaylandBackend()
            if text:
                b.write(text)
            c.stop()
            wait_for(lambda: b._session.broken)
            if text:
                assert "no longer on the clipboard" in str(raises(TransportError, b.close))
            b.close()               # there is nothing to lose, or no longer


def test_readers_that_stop_early():
    """Then the system would end a program that has asked for that, as some do."""
    with compositor() as c:
        code = ("import signal; signal.signal(signal.SIGPIPE, signal.SIG_DFL)\n" + COPY
                + "print(flush=True); sys.stdin.read()\n" + CLOSE)
        with subprocess.Popen([sys.executable, "-c", PATHS + code], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE) as p:
            assert p.stdout.readline() == b"done\n"
            for end in (lambda: None, lambda: p.communicate(timeout=10)):
                end()
                with c.paste() as pipe:
                    assert pipe.read(1) == b"x"
                with c.paste() as pipe:
                    assert len(pipe.read()) == 1_000_000
            assert p.returncode == 0


def test_compositor_goes_as_we_send():
    """The same, for whoever sends."""
    with compositor() as c:
        code = ("import signal; signal.signal(signal.SIGPIPE, signal.SIG_DFL)\n"
                "from clipstream import transport, wayland\n"
                "s = wayland.Session(); s._end_thread(); print('ready', flush=True)\n"
                "sys.stdin.read()\n"
                "for fd in (None, 0):\n"
                "    try:\n"
                "        with s._lock: s._send(b'x', fd=fd)\n"
                "    except transport.TransportBusy: print('told')\n")
        with subprocess.Popen([sys.executable, "-c", PATHS + code], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE) as p:
            assert p.stdout.readline() == b"ready\n"
            c.stop()
            wait_for(lambda: not c.clients)
            out, _ = p.communicate(timeout=10)
            assert (p.returncode, out) == (0, b"told\ntold\n"), (p.returncode, out)


def test_garbage_in_the_process_that_stays():
    """What the program no longer needs may include files. Their numbers are ours by then."""
    with compositor() as c:
        code = ("import gc; gc.set_threshold(1_000_000)\n"  # not yet
                "from clipstream.wayland import Session; real = Session._paste\n"
                "for _ in range(30):\n"
                "    ring = [open(os.devnull)]; ring.append(ring)\n"
                "del ring\n"
                "def paste(self, fd):\n"
                "    gc.set_threshold(1); [[] for _ in range(99)]\n"
                "    return real(self, fd)\n"
                "Session._paste = paste\n")
        out = _run(code + COPY + CLOSE)
        assert out.returncode == 0, out
        for _ in range(20):
            with c.paste() as pipe:
                assert len(pipe.read()) == 1_000_000


def test_nobody_can_stay():
    for name, how in (("refused", {"side_effect": RuntimeError("refused")}),
                      ("too many", {"side_effect": OSError("too many")})):
        with compositor(), mock.patch.object(os, "fork", **how):
            b = cb.WaylandBackend()
            b.write(b"x")
            error = str(raises(TransportError, b.close))
            assert "no longer on the clipboard" in error and name in error
            b.write(b"x")
            with mock.patch.object(cb.log, "warning") as warning:
                b._exit()
            assert name in str(warning.call_args)
    with compositor():
        b = cb.WaylandBackend()
        b.write(b"x")
        real, us = os.fork, os.getpid()

        def only_once():
            if os.getpid() != us:
                raise OSError
            return real()
        with mock.patch.object(os, "fork", only_once), warnings.catch_warnings(action="ignore"):
            assert "can't start" in str(raises(TransportError, b.close))
        b.write(b"x")               # and if it has started, but can't go on
        with (mock.patch.object(os, "setsid", side_effect=OSError),
              warnings.catch_warnings(action="ignore")):
            assert "can't start" in str(raises(TransportError, b.close))


def test_program_ignores_its_children():
    """Or was started by one that does. Then we can't know, but it has worked."""
    with compositor() as c:
        out = _run("import signal; signal.signal(signal.SIGCHLD, signal.SIG_IGN)\n" + COPY + CLOSE)
        assert out.returncode == 0 and not out.stderr, out
        with c.paste() as pipe:
            assert len(pipe.read()) == 1_000_000


def test_no_room_for_a_paste():
    """With too many open files, the pipe doesn't arrive."""
    with compositor() as c, mock.patch.object(threading, "excepthook") as shown:
        s = wayland.Session()
        s.write(b"x")
        c.clients[0].send(s._source, 0, "text/plain")
        s._thread.join(5)
        assert "too many open files" in s.broken and not shown.called


def test_which_compositor():
    with compositor(), mock.patch.object(wayland, "Session", wraps=wayland.Session) as made:
        a = cb.get_backend()
        assert a.name == "wayland" and all(cb.get_backend() is a for _ in range(5))
        assert made.call_count == 1
        with compositor() as other:
            b = cb.get_backend()
            other.copy(b"there")
            wait_for(lambda: b.read() == b"there")
            assert a.read() == b""
            other.stop()
            wait_for(lambda: b._session.broken)
            with mock.patch.object(cb.shutil, "which", lambda _: None):
                raises(TransportError, cb.get_backend)  # and doesn't return the old one
        assert cb.get_backend() is a
        # Without that folder, it could be anyone's.
        folder = os.environ.pop("XDG_RUNTIME_DIR")
        with contextlib.chdir(folder):
            assert "XDG_RUNTIME_DIR" in str(raises(TransportError, wayland.Session))
        os.environ["XDG_RUNTIME_DIR"] = folder


def test_command_line():
    """What it copies stays when it has ended, whatever version of Python."""
    with compositor() as c, tempfile.TemporaryDirectory() as folder:
        cli = [sys.executable, "-m", "clipstream"]
        run = dict(cwd=os.path.dirname(HERE), stderr=subprocess.PIPE)
        out = subprocess.run([*cli, "bootstrap"], timeout=20, **run)
        assert out.returncode == 0 and out.stderr.count(b"\n") == 1, out
        with c.paste() as pipe:
            assert pipe.read().startswith(b"# clipstream")
        source = os.path.join(folder, "data")
        with open(source, "wb") as fh:
            fh.write(rand_bytes(300_000))
        with (subprocess.Popen([*cli, "recv", "--dest", os.path.join(folder, "out")], **run) as r,
              subprocess.Popen([*cli, "send", source], **run) as s):
            assert (s.wait(20), r.wait(20)) == (0, 0), (s.stderr.read(), r.stderr.read())
            assert b"Traceback" not in s.stderr.read() + r.stderr.read()
        with c.paste() as pipe:
            assert pipe.read().startswith(b"CS1:")
        wait_for(lambda: len(_left()) == 1)
        c.copy(b"other")
        wait_for(lambda: not _left())

        # Even if we are told to stop when all is done, and only that is left.
        late = ("import signal; from clipstream import cli, wayland\n"
                "real = wayland.Session.hand_over\n"
                "def hand_over(self):\n"
                "    os.kill(os.getpid(), signal.SIGTERM); real(self)\n"
                "wayland.Session.hand_over = hand_over\n"
                "sys.exit(cli.main(sys.argv[1:]))\n")
        with (subprocess.Popen([*cli, "recv", "--dest", os.path.join(folder, "2")], **run) as r,
              subprocess.Popen([sys.executable, "-c", PATHS + late, "send", source], **run) as s):
            codes = s.wait(20), r.wait(20)
            assert codes == (0, 0), (codes, s.stderr.read(), r.stderr.read())
            assert b"Traceback" not in s.stderr.read()


def test_another_thread_connects_again():
    """While we ask for the token. Then that must not pass for one of the new session."""
    with compositor() as c:
        b = cb.WaylandBackend()
        c.copy(b"old")
        old = b._live()
        old._sync()
        old.broken = "gone"
        assert b._live() is not old
        with mock.patch.object(b, "_live", lambda: old):
            seen = b.token()
        for i in range(old.changes + 1):
            assert b.token() != seen, i
            c.copy(b"new")
            b._session._sync()


def test_compositor_ends_as_we_answer():
    with compositor() as c, mock.patch.object(threading, "excepthook") as shown:
        s = wayland.Session()
        s.write(b"x")
        def send(*_, **__):
            s.broken = "gone"
            raise TransportBusy("lost the compositor: gone")
        with mock.patch.object(s, "_send", send):
            c.copy(b"other")
            s._thread.join(5)
        assert s.broken == "gone" and not shown.called
        source, sink = os.pipe()
        s._pastes[sink] = memoryview(b"")
        s.close()
        with open(source, "rb") as pipe:
            assert pipe.read() == b""  # we have closed it


def test_transfer():
    data = rand_bytes(3_000_000)
    with compositor() as c:
        one_way(cb.WaylandBackend(), cb.WaylandBackend(), data, idle_timeout=20)
        assert len(c.clients) == 2
    with compositor():              # as with `get_backend`, both in one process
        shared = cb.WaylandBackend()
        one_way(shared, shared, data, idle_timeout=20)


if __name__ == "__main__":
    main(globals())
