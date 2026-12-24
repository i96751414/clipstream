"""Two real CLI processes sharing a (file-backed) clipboard."""
import os
import signal
import subprocess
import sys
import tempfile
import time

from _util import main, rand_bytes, wait_for

from clipstream.frame import F_RST, Frame

HERE = os.path.dirname(os.path.abspath(__file__))
WINDOWS = sys.platform == "win32"


class Bench:
    def __init__(self):
        self.dir = tempfile.mkdtemp(prefix="cs_cli_")
        self.src, self.dst = self.path("src.bin"), self.path("out")

    def path(self, name):
        return os.path.join(self.dir, name)

    def cli(self, *args, connect=None):
        env = dict(os.environ, CLIPSTREAM_TEST_CLIP=self.path("clip"))
        if connect:
            env["CLIPSTREAM_TEST_CONNECT"] = str(connect)
        return subprocess.Popen(
            [sys.executable, os.path.join(HERE, "_file_clipboard_cli.py"), *args],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            # On Windows, only a process group of its own can be interrupted.
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if WINDOWS else 0)

    def make(self, size):
        with open(self.src, "wb") as fh:
            fh.write(rand_bytes(size))

    def started(self):
        wait_for(lambda: os.path.exists(self.path("out/src.bin")), 10)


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
        finish(s, 0, "sent:")
        finish(r, 0, "recv:")
        assert same(b.src, os.path.join(out, "src.bin"))


def test_receiver_after_failed_sender():
    b = Bench()
    b.make(1000)
    finish(b.cli("send", b.src, connect=0.5), 1, "handshake timed out")
    with open(b.path("clip")) as fh:  # no connection request left behind
        assert Frame.unpack(fh.read()).flags & F_RST
    r = b.cli("recv", "--dest", b.dst)
    time.sleep(0.5)
    finish(b.cli("send", b.src), 0)
    finish(r, 0)


def test_missing_path_fails_before_connecting():
    b = Bench()
    finish(b.cli("send", b.path("nope")), 1, "error:", "nope", timeout=5)
    assert not os.path.exists(b.path("clip"))


def test_bad_options():
    b = Bench()
    for opt in (["--mtu", "0"], ["--poll", "-1"], ["--idle-timeout", "nan"]):
        finish(b.cli("recv", *opt), 2)


def test_interrupt_ends_both_sides():
    for victim in ("send", "recv"):
        b = Bench()
        b.make(60_000_000)
        r = b.cli("recv", "--dest", b.dst)
        s = b.cli("send", b.src)
        b.started()
        hit, other = (s, r) if victim == "send" else (r, s)
        interrupt(hit)
        finish(hit, 130, "interrupted")
        finish(other, 1, "reset by peer: interrupted")


def test_interrupt_while_waiting_for_peer():
    b = Bench()
    r = b.cli("recv", "--dest", b.dst)
    time.sleep(1.5)
    interrupt(r)
    finish(r, 130, "interrupted", timeout=5)


def test_killed_sender_times_out():
    b = Bench()
    b.make(60_000_000)
    r = b.cli("recv", "--dest", b.dst, "--idle-timeout", "2")
    s = b.cli("send", b.src)
    b.started()
    s.kill()
    s.communicate()
    finish(r, 1, "no response from peer")


def test_unsafe_entries_reported():
    b = Bench()
    os.mkdir(b.path("tree"))
    os.symlink("/usr/bin/python3", b.path("tree/python"))
    with open(b.path("tree/ok.txt"), "w") as fh:
        fh.write("ok")
    r = b.cli("recv", "--dest", b.dst)
    finish(b.cli("send", b.path("tree")), 0)
    finish(r, 1, "NOT extracted", "tree/python")
    assert os.listdir(b.path("out/tree")) == ["ok.txt"]


if __name__ == "__main__":
    main(globals(), workers=4)
