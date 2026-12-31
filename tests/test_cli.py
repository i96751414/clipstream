"""Two real CLI processes sharing a (file-backed) clipboard."""
import contextlib
import os
import random
import re
import select
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from unittest import mock

from _util import copy, main, raises, rand_bytes, wait_for

from clipstream import cli, transfer
from clipstream.clipboard import Backend, WindowsBackend
from clipstream.frame import F_RST, Frame

HERE = os.path.dirname(os.path.abspath(__file__))
WINDOWS = sys.platform == "win32"
# Bytes that take about 2 s to send, to interrupt that
LONG = 8_000_000
# With `late_signals`, too. On Windows we can't do that, but before Python 3.14 they are late.
LATE = (False,) if WINDOWS else (False, True)


class Bench:
    def __init__(self):
        self.dir = tempfile.mkdtemp(prefix="cs_cli_")
        self.src, self.dst = self.path("src.bin"), self.path("out")

    def path(self, name):
        return os.path.join(self.dir, name)

    def cli(self, *args, connect=None, old_tar=False, folder_limit=None, stalled=None,
            interrupt_lock=None, slow_files=None,
            late_signals=False, **popen):
        env = dict(os.environ, CLIPSTREAM_TEST_CLIP=self.path("clip"))
        if connect:
            env["CLIPSTREAM_TEST_CONNECT"] = str(connect)
        if old_tar:
            env["CLIPSTREAM_TEST_OLD_TAR"] = "1"
        if folder_limit:
            env["CLIPSTREAM_TEST_FOLDER_LIMIT"] = str(folder_limit)
        if stalled:
            env["CLIPSTREAM_TEST_STALLED"] = stalled
        if slow_files:
            env["CLIPSTREAM_TEST_SLOW_FILES"] = str(slow_files)
        if late_signals:
            env["CLIPSTREAM_TEST_LATE_SIGNALS"] = "1"
        if interrupt_lock:
            env["CLIPSTREAM_TEST_INTERRUPT_LOCK"] = str(interrupt_lock)
        return subprocess.Popen(
            [sys.executable, os.path.join(HERE, "_file_clipboard_cli.py"), *args],
            env=env, **{
                "stdout": subprocess.PIPE, "stderr": subprocess.STDOUT, "text": True,
                # On Windows, only a process group of its own can be interrupted.
                "creationflags": subprocess.CREATE_NEW_PROCESS_GROUP if WINDOWS else 0,
                **popen})

    def pipe(self, *args, source=b"", **popen):
        """`clipstream pipe`, reading ``source``: bytes, or subprocess.PIPE."""
        if isinstance(source, bytes):
            fh = tempfile.TemporaryFile()
            fh.write(source)
            fh.seek(0)
            source = fh
        return self.cli("pipe", *args, stdin=source, stderr=subprocess.PIPE, text=False,
                        **popen)

    def make(self, size):
        with open(self.src, "wb") as fh:
            fh.write(rand_bytes(size))

    def started(self):
        wait_for(lambda: os.path.isdir(self.dst) and os.listdir(self.dst), 10)


def until_connected(p):
    while b"connected" not in (line := p.stderr.readline()):
        assert line, "it has ended"


def interrupt(p):
    p.send_signal(signal.CTRL_BREAK_EVENT if WINDOWS else signal.SIGINT)


def finish(p, code, *texts, timeout=15):
    try:
        out, _ = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        p.kill()
        raise AssertionError(f"hung; output: {p.communicate()[0]}")
    assert p.returncode == code, (p.returncode, out)
    for t in texts:
        assert t in out, out


def wait_for_text(p, text, timeout=15):
    """Read the output of ``p`` up to ``text``. The rest is left for `finish`."""
    out, end = "", time.monotonic() + timeout
    while not out.endswith(text):
        ready, _, _ = select.select([p.stdout], [], [], max(0, end - time.monotonic()))
        got = os.read(p.stdout.fileno(), 1) if ready else b""
        if not got:
            p.kill()
            raise AssertionError(f"no {text!r} in: {out}")
        out += got.decode()


def same(a, b):
    with open(a, "rb") as x, open(b, "rb") as y:
        return x.read() == y.read()


def test_transfers_back_to_back_in_both_roles():
    b = Bench()
    b.make(1_500_000)
    for i, (rr, sr, extra) in enumerate([
            ([], [], []), (["--role", "active"], ["--role", "passive"], []),
            ([], [], ["--password", "pw"])]):
        out = b.path(f"out{i}")
        r = b.cli("recv", "--dest", out, *rr, *extra)
        s = b.cli("send", b.src, *sr, *extra)
        roles = ("passive", "active") if rr else ("active", "passive")
        finish(s, 0, f"backend=file role={roles[0]},", "connected; sending", "sent:")
        finish(r, 0, f"backend=file role={roles[1]},", "connected; receiving", "recv:")
        assert same(b.src, os.path.join(out, "src.bin"))


def test_receiver_after_failed_sender():
    b = Bench()
    b.make(1000)
    finish(b.cli("send", b.src, connect=0.5), 1, "handshake timed out")
    with open(b.path("clip"), "rb") as fh:  # no connection request left behind
        assert Frame.unpack(fh.read()).flags & F_RST
    r = b.cli("recv", "--dest", b.dst)
    time.sleep(0.5)
    finish(b.cli("send", b.src), 0)
    finish(r, 0)


def test_missing_path_fails_before_connecting():
    b = Bench()
    finish(b.cli("send", b.path("nope")), 1, "error:", "nope", timeout=5)
    assert not os.path.exists(b.path("clip"))


def test_unusable_destination_fails_before_connecting():
    b = Bench()
    b.make(10)
    for dest in (b.src, os.path.join(b.src, "below")):
        finish(b.cli("recv", "--dest", dest), 1, "error:", "src.bin", timeout=5)
    finish(b.cli("recv", "--dest", ""), 1, "error:", "No such file", timeout=5)
    assert not os.path.exists(b.path("clip"))
    finish(b.cli("recv", "--dest", b.dst, connect=0.2), 1, "handshake timed out")
    assert not os.path.exists(b.dst)  # only made once there is something to receive


def test_receiver_warns_if_python_has_known_holes():
    b = Bench()
    for old in (True, False):
        p = b.cli("recv", "--dest", b.dst, connect=0.2, old_tar=old)
        out, _ = p.communicate(timeout=10)
        # The Python that runs this may be an old one itself.
        old = old or transfer.extraction_has_known_holes()
        assert ("warning: this Python" in out) == old, out
    out, _ = b.cli("recv", "--dest", b.dst, "--password", "pw", connect=0.2,
                   old_tar=True).communicate(timeout=10)
    assert "warning" not in out, out            # that is what it advises
    b.make(10)
    assert "warning" not in b.cli("send", b.src, connect=0.2,
                                  old_tar=True).communicate(timeout=10)[0]


def test_bad_options():
    b = Bench()
    for opt in (["--mtu", "0"], ["--poll", "-1"], ["--idle-timeout", "nan"]):
        finish(b.cli("recv", *opt), 2)


def test_poll_interval_depends_on_the_platform():
    class Windows(Backend):
        poll = WindowsBackend.poll

    def poll(backend, *options):
        args = cli._parser().parse_args(["recv", *options])
        return cli._make_conn(args, backend, active=False).poll

    assert (poll(Windows()), poll(Backend())) == (0.005, 0.03)
    assert poll(Windows(), "--poll", "0.2") == poll(Backend(), "--poll", "0.2") == 0.2


def test_rewrite_pause_option():
    def pause(*options):
        args = cli._parser().parse_args(["pipe", *options])
        return cli._make_conn(args, Backend(), active=True)._protocol._rewrites.longest

    assert [pause(), pause("--rewrite-pause", "3"), pause("--rewrite-pause", "0")] == [0.1, 3, 0]


def test_interrupt_ends_both_sides():
    for victim in ("send", "recv"):
        b = Bench()
        b.make(LONG)
        r = b.cli("recv", "--dest", b.dst)
        s = b.cli("send", b.src)
        b.started()
        hit, other = (s, r) if victim == "send" else (r, s)
        interrupt(hit)
        finish(hit, 130, "interrupted")
        finish(other, 1, "reset by peer: interrupted")
        assert os.listdir(b.dst) == [], "left a partial file"


def test_terminated_receiver_cleans_up():
    if WINDOWS:
        return  # can't be told in time there
    b = Bench()
    b.make(LONG)
    r = b.cli("recv", "--dest", b.dst)
    s = b.cli("send", b.src)
    b.started()
    r.terminate()
    finish(r, 130, "interrupted")
    finish(s, 1, "reset by peer: interrupted")
    assert os.listdir(b.dst) == []


def test_interrupt_while_the_peer_is_stalled():
    # Its clipboard hangs. SIGSTOP would do too, but made CI's macOS machines hang as a whole.
    b = Bench()
    b.make(LONG)
    stalled = b.path("stalled")
    r = b.cli("recv", "--dest", b.dst, stalled=stalled)
    s = b.cli("send", b.src)
    b.started()
    with open(stalled, "w"):
        pass
    time.sleep(0.5)  # until the send buffer is full
    interrupt(s)
    finish(s, 130, "interrupted", timeout=8)
    r.kill()
    r.communicate()


def test_interrupt_as_a_lock_is_taken():
    """It must not stay taken: the peer would never hear of it."""
    running = []
    stdin, theirs = os.pipe()  # never ends
    for args, other in (["send", "SRC"], ["recv", "--dest", "DST"]), \
                       (["recv", "--dest", "DST"], ["send", "SRC"]), \
                       (["pipe"], ["pipe", "--listen"]), \
                       (["pipe", "--listen"], ["pipe"]), \
                       (["forward", "--allow-all"], ["forward", "--listen", "--allow-all"]):
        b = Bench()
        b.make(LONG)
        paths = {"SRC": b.src, "DST": b.dst}
        q = b.cli(*[paths.get(arg, arg) for arg in other], stdin=stdin)
        p = b.cli(*[paths.get(arg, arg) for arg in args], stdin=stdin,
                  interrupt_lock=1)
        running.append((b, p, q))
    for b, p, q in running:
        finish(p, 130, "interrupted")
        finish(q, 1, "reset by peer: interrupted")
        assert not os.path.exists(b.dst) or os.listdir(b.dst) == [], "left a partial file"
    os.close(stdin); os.close(theirs)


def test_interrupt_ends_what_we_do_with_data_that_has_arrived():
    """It could overwrite thousands of files."""
    b = Bench()
    os.mkdir(b.src)
    for i in range(3000):
        with open(os.path.join(b.src, str(i)), "w"):
            pass
    r = b.cli("recv", "--dest", b.dst, slow_files=0.002)
    s = b.cli("send", b.src)
    into = os.path.join(b.dst, os.path.basename(b.src))
    wait_for(lambda: os.path.isdir(into) and len(os.listdir(into)) > 100, 15)
    interrupt(r)
    said = time.monotonic()
    before = len(os.listdir(into))
    out, _ = r.communicate(timeout=15)
    took = time.monotonic() - said
    finish(s, 1, "reset by peer: interrupted")
    after = os.listdir(into)
    assert r.returncode == 130 and out.endswith("interrupted\n"), out
    assert len(after) < before + 300, (before, len(after), took)
    assert not [name for name in after if not name.isdigit()], "left a partial file"


def test_interrupt_ends_our_output():
    b = Bench()
    q = b.pipe("--listen", source=subprocess.PIPE)
    p = b.pipe(source=bytes(LONG))
    until_connected(q)
    time.sleep(1)  # until the pipe is full, and more has arrived
    interrupt(q)
    time.sleep(0.4)  # until it knows, but not until it ends
    assert len(q.stdout.read()) < 500_000
    assert q.wait(5) == 130
    finish_pipe(p, 1, "reset by peer: interrupted", timeout=5)
    q.communicate()


def test_interrupt_while_nobody_reads_our_output():
    b = Bench()
    q = b.pipe("--listen", source=subprocess.PIPE)
    p = b.pipe(source=bytes(LONG))
    until_connected(q)
    time.sleep(1)  # until the pipe is full
    interrupt(q)
    assert q.wait(5) == 130
    finish_pipe(p, 1, "reset by peer: interrupted", timeout=5)
    q.communicate()


def test_unexpected_errors_are_shown():
    shown = []
    work = cli._Work()
    with (mock.patch.object(cli, "_when_stopped"),
          mock.patch.object(threading, "excepthook", lambda args: shown.append(args.exc_type))):
        e = raises(RuntimeError, work.run, lambda: {}["nothing"])
        work.wait(5)
    assert shown == [KeyError] and "unexpected" in str(e)


def test_there_is_time_to_show_unexpected_errors():
    shown = []

    def show_slowly(args):
        time.sleep(0.3)
        shown.append(args.exc_type)

    with (tempfile.TemporaryDirectory() as folder,
          mock.patch.multiple(cli, _when_stopped=mock.DEFAULT, _ignore_signals=mock.DEFAULT,
                              _show_messages=mock.DEFAULT, _serve=mock.DEFAULT) as mocked,
          mock.patch.object(threading, "excepthook", show_slowly)):
        mocked["_serve"].side_effect = KeyError
        assert cli.main(["recv", "--dest", folder, "--via", f"file:{folder}/slot"]) == 1
        assert shown == [KeyError]


def test_work_gets_some_time_to_clean_up():
    work, cleaned, go_on = cli._Work(), [], threading.Event()

    def clean_up_slowly():
        work.check()
        stop[0]()
        try:
            work.check()
        except RuntimeError as e:
            time.sleep(0.2)
            cleaned.append(str(e))
            go_on.wait()

    stop = []
    with mock.patch.object(cli, "_when_stopped", stop.append):
        raises(KeyboardInterrupt, work.run, clean_up_slowly)
    work.wait(0.5)
    assert cleaned == ["interrupted"] and work._thread.is_alive()
    go_on.set()
    work.wait(5)
    assert not work._thread.is_alive()


def test_end_of_stdin_is_none_if_ctrl_c_caused_it():
    """It also ends the program that writes to us. The peer must not take a part for everything."""
    for late in LATE:
        b = Bench()
        q = b.pipe("--listen", source=b"")
        p = b.pipe(source=subprocess.PIPE, late_signals=late)
        until_connected(p)
        p.stdin.write(b"a part")
        p.stdin.flush()
        assert q.stdout.read(6) == b"a part"
        time.sleep(0.5)  # until our end has arrived too, so that all could end properly
        interrupt(p)
        time.sleep(0.1)
        finish_pipe(p, 130, "interrupted", timeout=5)  # ends its stdin
        finish_pipe(q, 1, "reset by peer: interrupted", timeout=5)


def fill(pipe):
    """From now on, writing to it blocks."""
    os.set_blocking(pipe, False)
    with contextlib.suppress(BlockingIOError):
        while True:
            os.write(pipe, b"x")
    os.set_blocking(pipe, True)


def test_peer_hears_of_ctrl_c_even_if_our_reader_ends_first():
    for late in LATE:
        b = Bench()
        q = b.pipe("--listen", source=subprocess.PIPE, late_signals=late)
        p = b.pipe(source=subprocess.PIPE)
        until_connected(q)
        q.stdout.close()
        interrupt(q)
        time.sleep(0.1)
        with contextlib.suppress(OSError):  # it may know already
            p.stdin.write(b"data")
            p.stdin.flush()
        assert q.wait(5) == 130
        finish_pipe(p, 1, "reset by peer: interrupted", timeout=5)
        q.stdout = None
        q.communicate()


def test_error_of_stdin_is_none_if_ctrl_c_caused_it():
    work = mock.Mock()
    with open(os.devnull) as fh, mock.patch.object(sys, "stdin", fh):
        stdin = cli._Stdin(work)
    with mock.patch.object(stdin, "_file") as file:
        file.read.side_effect = OSError("terminal closed")
        raises(OSError, stdin.read, 10)
        work.check_signals.side_effect = RuntimeError("interrupted")
        raises(RuntimeError, stdin.read, 10)


def test_no_summary_if_we_are_to_stop():
    args = cli._parser().parse_args(["recv"])
    work = cli._Work()
    with (mock.patch.object(cli, "recv_path", return_value=5),
          mock.patch.object(cli.RateMeter, "done") as summary):
        cli._serve(args, mock.Mock(), [], cli.AllowList(), cli.SkipList(), work)
        assert summary.call_count == 1
        work._stop()
        raises(RuntimeError, cli._serve, args, mock.Mock(), [], cli.AllowList(), cli.SkipList(),
               work)
        assert summary.call_count == 1


def test_no_connection_request_stays_if_our_messages_are_blocked():
    if WINDOWS:
        return  # as test_peer_is_told_if_our_messages_are_blocked
    b = Bench()
    b.make(1000)
    ours, theirs = os.pipe()
    p = b.cli("send", b.src, connect=1, stderr=theirs)
    while b"waiting for peer" not in os.read(ours, 1000):
        pass
    fill(theirs)

    def refused():
        with contextlib.suppress(FileNotFoundError), open(b.path("clip"), "rb") as fh:
            return Frame.unpack(fh.read()).flags & F_RST
    wait_for(refused, 8)
    p.kill()
    p.communicate()
    os.close(ours); os.close(theirs)


def test_peer_is_told_if_our_messages_are_blocked():
    if WINDOWS:
        return  # needs a pipe that is full but doesn't block us
    for cmd in ("pipe", "forward"):
        b = Bench()
        ours, theirs = os.pipe()
        stdin, never = os.pipe()
        options = ["--allow-all"] * (cmd == "forward")
        q = b.cli(cmd, "--listen", *options, stdin=stdin)
        p = b.cli(cmd, *options, stdin=stdin, stdout=subprocess.DEVNULL, stderr=theirs)
        seen = b""
        while (b"ready" if cmd == "forward" else b"connected") not in seen:
            seen += os.read(ours, 1000)
        fill(theirs)
        interrupt(p)
        finish(q, 1, "reset by peer: interrupted", timeout=8)
        p.kill()
        p.wait()
        for fd in (ours, theirs, stdin, never):
            os.close(fd)


def test_partial_file_is_removed_even_if_that_takes_longer():
    b = Bench()
    b.make(1000)
    r = b.cli("recv", "--dest", b.dst, slow_files=2.5)
    s = b.cli("send", b.src)
    b.started()
    interrupt(r)
    finish(r, 130, "interrupted")
    finish(s, 1, "reset by peer: interrupted")
    assert not [name for name in os.listdir(b.dst) if name.endswith(".part")]


def test_no_thread_for_the_work_is_an_error_like_others():
    work = cli._Work()
    with (mock.patch.object(cli, "_when_stopped"),
          mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("too many"))):
        raises(RuntimeError, work.run, lambda: None)
        work.wait(5)


def test_progress_is_shown_on_a_terminal():
    if WINDOWS:
        return  # no pseudo-terminals in its standard library
    b = Bench()
    b.make(LONG)
    ours, theirs = os.openpty()
    shown = bytearray()

    def read():  # all the time, as macOS only keeps about 1 KB for us
        while b"END" not in shown:
            shown.extend(os.read(ours, 1000))

    reader = threading.Thread(target=read, daemon=True)
    reader.start()
    r = b.cli("recv", "--dest", b.dst, stderr=theirs)
    finish(b.cli("send", b.src, stderr=theirs), 0)
    finish(r, 0)
    os.write(theirs, b"END")
    reader.join(5)
    for label in (b"sent", b"recv"):  # each is drawn over by the next one
        assert re.search(label + rb": [^\n]*\r(?!\n)", shown), shown
    os.close(ours); os.close(theirs)


def test_interrupt_while_the_clipboard_hangs_and_nobody_is_there():
    b = Bench()
    stalled = b.path("stalled")
    p = b.cli("recv", "--dest", b.dst, stalled=stalled)
    time.sleep(1)
    with open(stalled, "w"):
        pass
    time.sleep(0.5)
    interrupt(p)
    finish(p, 130, "interrupted", timeout=5)


def test_interrupt_while_waiting_for_peer():
    b = Bench()
    r = b.cli("recv", "--dest", b.dst)
    time.sleep(1.5)
    interrupt(r)
    finish(r, 130, "interrupted", timeout=5)


def test_killed_sender_times_out():
    b = Bench()
    b.make(LONG)
    r = b.cli("recv", "--dest", b.dst, "--idle-timeout", "2")
    s = b.cli("send", b.src)
    b.started()
    s.kill()
    s.communicate()
    finish(r, 1, "no response from peer")


def finish_pipe(p, code, *texts, timeout=15):
    """-> its stdout"""
    try:
        out, err = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        p.kill()
        raise AssertionError(f"hung; stderr: {p.communicate()[1]}")
    assert p.returncode == code, (p.returncode, err)
    for t in texts:
        assert t in err.decode(), err
    return out


def test_pipe_both_ways_at_once():
    b = Bench()
    x, y = rand_bytes(700_000) + b"\r\n\x1a", b"\n" + rand_bytes(300_000)  # binary-safe?
    q = b.pipe("--listen", source=y)
    p = b.pipe(source=x)
    got = []
    t = threading.Thread(target=lambda: got.append(finish_pipe(q, 0)))
    t.start()  # both outputs need draining
    assert finish_pipe(p, 0, "connected") == y
    t.join()
    assert got == [x]


def test_pipe_passes_bytes_on_at_once():
    b = Bench()
    q = b.pipe("--listen", source=subprocess.PIPE, bufsize=0)
    p = b.pipe(source=subprocess.PIPE, bufsize=0)
    for i in range(3):
        p.stdin.write(b"ping%d" % i)
        assert q.stdout.read(5) == b"ping%d" % i
        q.stdin.write(b"pong%d" % i)
        assert p.stdout.read(5) == b"pong%d" % i
    p.stdin.close(); p.stdin = None
    assert q.stdout.read() == b""  # the end of one direction leaves the other open
    q.stdin.write(b"bye")
    q.stdin.close(); q.stdin = None
    assert finish_pipe(p, 0) == b"bye"
    finish_pipe(q, 0)


def test_pipe_ends_the_output_of_a_socket():
    """socat and inetd use one socket for both directions."""
    if WINDOWS:
        return  # sockets can't be a process's stdin there
    b = Bench()
    ours, theirs = socket.socketpair()
    with ours:
        with theirs:
            q = b.pipe("--listen", source=theirs, stdout=theirs)
        p = b.pipe(source=b"question")
        ours.settimeout(10)
        with ours.makefile("rb") as fh:
            assert fh.read() == b"question"
        ours.sendall(b"answer")
        ours.shutdown(socket.SHUT_WR)
        assert finish_pipe(p, 0) == b"answer"
        finish_pipe(q, 0)


def test_pipe_reports_a_closed_output():
    b = Bench()
    q = b.pipe("--listen", source=subprocess.PIPE)
    q.stdout.close()
    p = b.pipe(source=b"x" * 1000)
    finish_pipe(p, 1, "reset by peer")
    _, err = q.stderr.read(), q.wait(5)
    assert q.returncode == 1, err


def test_stopped_pipe_tells_the_peer():
    if WINDOWS:
        return  # nothing to catch: a process is ended without notice
    for sig in (signal.SIGTERM, signal.SIGHUP):
        b = Bench()
        q = b.pipe("--listen", source=subprocess.PIPE)
        p = b.pipe(source=subprocess.PIPE)
        for x in (p, q):
            while b"connected" not in x.stderr.readline():
                pass
        p.send_signal(sig)
        p.wait(5)  # `finish_pipe` ends its stdin, which could be quicker
        finish_pipe(p, 130, "interrupted", timeout=5)
        finish_pipe(q, 1, "reset by peer: interrupted", timeout=5)


def shell_pipe(b, script, **popen):
    """Run a POSIX shell script in which $PIPE is `clipstream pipe`."""
    cli = os.path.join(HERE, "_file_clipboard_cli.py")
    env = dict(os.environ, CLIPSTREAM_TEST_CLIP=b.path("clip"),
               PIPE=f"{sys.executable} {cli} pipe",
               PYTHONUNBUFFERED="1")  # stray messages would show at once
    return subprocess.Popen(["sh", "-c", script], env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, **popen)


def test_pipe_never_takes_the_password_from_the_data():
    if WINDOWS:
        return  # asks the console, whatever stdin is
    b = Bench()
    p = shell_pipe(b, "seq 1 9999 | $PIPE --ask-password", start_new_session=True)
    finish_pipe(p, 1, "password", "CLIPSTREAM_PASSWORD", timeout=5)
    assert not os.path.exists(b.path("clip"))


def test_number_of_folders_is_limited_unless_told_otherwise():
    b = Bench()
    for i in range(20):
        os.makedirs(b.path(f"src.bin/{i}"))
    for extra, code in (([], 1), (["--no-folder-limit"], 0)):
        r = b.cli("recv", "--dest", b.dst, *extra, folder_limit=5000)
        finish(b.cli("send", b.src), code, *["--no-folder-limit"] * code)
        finish(r, code, *["too many folders", "--no-folder-limit"] * code)
    assert len(os.listdir(os.path.join(b.dst, "src.bin"))) == 20


def test_no_password_is_no_crash():
    if WINDOWS:
        return  # asks the console, whatever stdin is
    b = Bench()
    finish(b.cli("recv", "--ask-password", stdin=subprocess.DEVNULL, start_new_session=True),
           1, "error: no password given", timeout=5)
    for cmd in ("recv", "pipe"):
        ours, theirs = os.openpty()
        p = b.cli(cmd, "--ask-password", stdin=theirs, start_new_session=True)
        os.close(theirs)
        # Not before it asks: until then the terminal isn't set up, and drops what is typed.
        wait_for_text(p, "password: ")
        os.write(ours, b"\x04")  # Ctrl+D
        finish(p, 1, "error: no password given", timeout=5)
        os.close(ours)
    assert not os.path.exists(b.path("clip"))


def test_password_prompt_without_terminal_or_stdin():
    if WINDOWS:
        return  # no shell to close it with, and it asks the console
    b = Bench()
    p = b.cli("recv", "--ask-password", start_new_session=True, preexec_fn=lambda: os.close(0))
    finish(p, 1, "error: no terminal", "CLIPSTREAM_PASSWORD", timeout=5)
    assert not os.path.exists(b.path("clip"))


def test_pipe_with_closed_standard_files():
    if WINDOWS:
        return  # no shell to close them with
    for closed in ("<&-", ">&-"):
        b = Bench()
        finish_pipe(shell_pipe(b, f"$PIPE {closed}"), 1, "error:", "standard", timeout=5)
        assert not os.path.exists(b.path("clip"))  # before involving the peer
    b = Bench()
    q = shell_pipe(b, "$PIPE --listen --debug 2>&- </dev/null")
    finish_pipe(b.pipe(source=b"data"), 0)
    assert finish_pipe(q, 0) == b"data"  # and no messages among it


def test_peer_is_told_even_if_nobody_sees_our_messages():
    if WINDOWS:
        return  # as test_stopped_pipe_tells_the_peer
    b = Bench()
    p = b.pipe(source=subprocess.PIPE)
    p.stderr.readline()
    wait_for(lambda: os.path.exists(b.path("clip")))
    p.stderr.close()
    p.send_signal(signal.SIGHUP)
    assert p.wait(5) == 130
    with open(b.path("clip"), "rb") as fh:  # no connection request left behind
        assert Frame.unpack(fh.read()).flags & F_RST


def test_repeated_signals_do_not_stop_us_telling_the_peer():
    """A closed terminal hangs up twice, and its stdin fails."""
    if WINDOWS:
        return  # as test_stopped_pipe_tells_the_peer
    b = Bench()
    q = b.pipe("--listen", source=subprocess.PIPE)
    p = b.pipe(source=subprocess.PIPE)
    for x in (p, q):
        while b"connected" not in x.stderr.readline():
            pass
    for sig in (signal.SIGINT, signal.SIGHUP, signal.SIGHUP, signal.SIGTERM) * 5:
        p.send_signal(sig)
        time.sleep(0.002)
    finish_pipe(p, 130, "interrupted", timeout=5)
    finish_pipe(q, 1, "reset by peer: interrupted", timeout=5)


def test_lost_stderr_does_not_break_a_connection():
    if WINDOWS:
        return  # untried there
    for when in (b"waiting", b"connected"):
        b = Bench()
        q = b.pipe("--listen", "--debug", source=b"answer")
        p = b.pipe(source=subprocess.PIPE)
        while when not in q.stderr.readline():
            pass
        q.stderr.close(); q.stderr = None
        p.stdin.write(b"data")
        assert finish_pipe(p, 0) == b"answer"
        out, _ = q.communicate(timeout=5)
        assert (q.returncode, out) == (0, b"data"), when


def test_nohup_is_respected():
    if WINDOWS:
        return  # no SIGHUP there
    b = Bench()
    q = shell_pipe(b, "trap '' HUP; exec $PIPE --listen </dev/null")
    q.stderr.readline()
    q.send_signal(signal.SIGHUP)
    finish_pipe(b.pipe(source=b"data"), 0)
    assert finish_pipe(q, 0) == b"data"


def test_pipe_on_a_terminal_ends_with_the_peer():
    if WINDOWS:
        return  # no pseudo-terminals in its standard library
    b = Bench()
    ours, theirs = os.openpty()
    q = b.pipe("--listen", source=theirs)
    finish_pipe(b.pipe(source=b"data"), 0)
    assert finish_pipe(q, 0, timeout=5) == b"data"
    os.close(ours); os.close(theirs)


def test_listener_hints_at_a_wrong_password():
    b = Bench()
    q = b.pipe("--listen", "--password", "a", source=b"", connect=1)
    q.stderr.readline()
    finish_pipe(b.pipe("--password", "b", source=b"", connect=0.5), 1, "timed out")
    hint = []
    threading.Thread(target=lambda: hint.append(q.stderr.readline()), daemon=True).start()
    wait_for(lambda: hint, 5)
    assert b"different password" in hint[0], hint
    finish_pipe(b.pipe("--password", "a", source=b""), 0)  # it goes on listening
    finish_pipe(q, 0)


def free_port():
    """Not one that the system chooses itself, as it could give that to another test before
    ours uses it."""
    while True:
        port = random.randrange(10_000, 30_000)
        with contextlib.suppress(OSError), socket.create_server(("127.0.0.1", port)):
            return port


READY = "ready; "  # and not "already in use"


def until(p, text):
    """Read messages until one contains ``text``."""
    seen = []
    while text not in (line := p.stdout.readline()):
        assert line, seen
        seen.append(line)
    return line


def test_forward():
    b = Bench()
    with socket.create_server(("127.0.0.1", 0)) as service:
        service.settimeout(10)
        target = f"127.0.0.1:{service.getsockname()[1]}"
        port, proxy = free_port(), free_port()
        q = b.cli("forward", "--listen", "--allow", target)
        p = b.cli("forward", "-L", f"{port}:{target}", "-D", str(proxy))
        until(p, READY); until(q, READY)
        with socket.create_connection(("127.0.0.1", port), 10) as program:
            program.sendall(b"question")
            served, _ = service.accept()
            with served:
                assert served.recv(8) == b"question"
                served.sendall(b"answer")
                assert program.recv(6) == b"answer"
                until(q, f"opened {target}")
                interrupt(p)
                finish(p, 130, "interrupted")
                finish(q, 1, "reset by peer: interrupted")
                served.settimeout(5)
                try:
                    assert served.recv(1) != b"", "looks like a proper end"
                except ConnectionError:
                    pass


def test_idle_forward_leaves_the_clipboard_to_the_user():
    b = Bench()

    def patiently(fn, *args):
        while True:
            try:
                return fn(*args)
            except PermissionError:  # Windows, while someone else uses it
                time.sleep(0.001)

    class Clipboard:
        def read(self):
            with patiently(open, b.path("clip")) as fh:
                return fh.read()

        def write(self, text):
            with open(b.path("copied"), "w") as fh:
                fh.write(text)
            patiently(os.replace, b.path("copied"), b.path("clip"))

    with socket.create_server(("127.0.0.1", 0)) as service:
        service.settimeout(10)
        target, port = f"127.0.0.1:{service.getsockname()[1]}", free_port()
        q = b.cli("forward", "--listen", "--allow", target, "--idle-timeout", "1")
        p = b.cli("forward", "-L", f"{port}:{target}", "--idle-timeout", "1")
        until(p, READY); until(q, READY)
        copy("the user's text", Clipboard())
        time.sleep(2.2)
        assert Clipboard().read() == "the user's text"
        with socket.create_connection(("127.0.0.1", port), 10) as program:
            program.sendall(b"x")
            with service.accept()[0] as served:
                assert served.recv(1) == b"x"
    interrupt(p)
    finish(p, 130, "interrupted")
    finish(q, 1, "reset by peer: interrupted")


def test_keep_copy_option():
    def keep(cmd, *opt):
        args = cli._parser().parse_args([*cmd, *opt])
        return cli._make_conn(args, Backend(), active=True)._protocol._keep_copy

    forward = ["forward", "-D", "1080"]
    assert [keep(forward), keep(forward, "--keep-copy", "5"), keep(forward, "--keep-copy", "0"),
            keep(forward, "--keep-copy", "none")] == [600, 5, 0, float("inf")]
    assert keep(["pipe"]) == keep(["recv"]) == keep(["send", "x"]) == 0
    for wrong in ("-1", "nan", "inf", "x", ""):
        raises(SystemExit, keep, forward, "--keep-copy", wrong)
    raises(SystemExit, keep, ["pipe"], "--keep-copy", "5")   # they could wait for ever


def test_forward_raises_the_limit_on_open_files():
    if WINDOWS:
        return  # has none
    import resource
    hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
    b = Bench()
    with socket.create_server(("127.0.0.1", 0)) as service:
        service.settimeout(10)
        target, port = f"127.0.0.1:{service.getsockname()[1]}", free_port()
        limit = {"preexec_fn": lambda: resource.setrlimit(resource.RLIMIT_NOFILE, (64, hard))}
        q = b.cli("forward", "--listen", "--allow", target, **limit)
        p = b.cli("forward", "-L", f"{port}:{target}", **limit)
        until(p, READY)
        programs = [socket.create_connection(("127.0.0.1", port), 10) for _ in range(100)]
        for s in programs:
            s.sendall(b"x")
        for _ in programs:
            assert service.accept()[0].recv(1) == b"x"
        interrupt(p)
        finish(p, 130)
        finish(q, 1)
        for s in programs:
            s.close()


def test_forward_with_something_else_on_the_other_side():
    b = Bench()
    q = b.pipe("--listen", source=b"some data")
    finish(b.cli("forward", "--allow", "a:1"), 1, "expected 'pipe'", "found 'forward'")
    finish_pipe(b.pipe(source=b"more"), 0)              # it goes on listening
    assert finish_pipe(q, 0) == b"more"


def test_commands_that_do_not_fit_together():
    b = Bench()
    b.make(1000)
    for listen, wrong, right in (
            (["recv", "--dest", b.dst], ["pipe"], ["send", b.src]),
            (["pipe", "--listen"], ["send", b.src], ["pipe"]),
            (["send", b.src, "--role", "passive"], ["send", b.src],
             ["recv", "--dest", b.dst, "--role", "active"])):
        q = b.cli(*listen, stdin=subprocess.DEVNULL)
        finish(b.cli(*wrong, stdin=subprocess.DEVNULL), 1, "expected", "found " + repr(wrong[0]))
        finish(b.cli(*right, stdin=subprocess.DEVNULL), 0)
        finish(q, 0)


def test_forward_fails_before_connecting():
    b = Bench()
    for opt in ([], ["-L", "80"], ["-L", "80:a"], ["-L", "0:a:80"], ["-L", "80:a:x"],
                ["-D", "x"], ["-D", "00000199999"], ["-D", "127.0.0.1:1080"],
                ["--allow", "a"], ["--allow", "a*:80"]):
        finish(b.cli("forward", *opt), 2, "clipstream forward: error:" if opt else "needs -L")
    finish(b.cli("forward", "-D", "1080", "-L", "1080:a:80"), 2, "a port of its own")
    with socket.create_server(("127.0.0.1", 0)) as s:
        port = s.getsockname()[1]
        finish(b.cli("forward", "-D", str(port)), 1, f"can't listen on port {port}")
    assert not os.path.exists(b.path("clip"))


def test_forward_warns_if_anyone_can_connect_to_everything():
    b = Bench()
    warning = "warning: without a password"
    for opt, warns in ((["--allow-all"], True), (["--allow", "*:*"], True),
                       (["--allow-all", "--password", ""], True), (["--allow", "*:443"], False),
                       (["--allow-all", "--password", "x"], False)):
        p = b.cli("forward", *opt, connect=0.2)
        out, _ = p.communicate(timeout=10)
        assert (warning in out) == warns, (opt, out)
        assert ("any program that can use the shared clipboard can" in out) == warns, out
    for via in (["--via", "file:" + b.path("slot")],
                ["--via-in", "file:" + b.path("a"), "--via-out", "file:" + b.path("b")]):
        out, _ = b.cli("forward", "--allow-all", *via, connect=0.2).communicate(timeout=10)
        assert "any program that can use what you share can" in out, out


def test_unsafe_entries_reported():
    b = Bench()
    os.mkdir(b.path("tree"))
    os.symlink("/usr/bin/python3", b.path("tree/python"))
    with open(b.path("tree/ok.txt"), "w") as fh:
        fh.write("ok")
    r = b.cli("recv", "--dest", b.dst)
    # Both sides have to know.
    finish(b.cli("send", b.path("tree")), 1, "sent:", "NOT extracted", "tree/python")
    finish(r, 1, "NOT extracted", "tree/python")
    assert os.listdir(b.path("out/tree")) == ["ok.txt"]


if __name__ == "__main__":
    main(globals(), workers=4)
