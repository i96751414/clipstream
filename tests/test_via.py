"""A file or commands instead of the clipboard."""
import contextlib
import errno
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
from unittest import mock

import _util
from _util import FAST, SharedSlot, Slot, connect, main, one_way, raises, rand_bytes, wait_for

import clipstream
from clipstream import via
from clipstream.frame import F_ACK, F_DATA, Frame, ROLE_ACTIVE
from clipstream.link import FrameLink
from clipstream.transport import Transport, TransportBusy, TransportError
from clipstream.via import ViaTransport

WINDOWS = sys.platform == "win32"
PROJECT = os.path.dirname(os.path.dirname(via.__file__))
FRAME = Frame(flags=F_ACK, tx=1).pack()

TOOL = '''
import os, sys, time
what, path = sys.argv[1:3]
if what == "get":                       # like redis-cli, adds a line end
    try:
        with open(path) as fh:
            print(fh.read())
    except OSError:
        print()
elif what == "set":
    with open(path + ".new", "w") as fh:
        fh.write(sys.stdin.read())
    while True:
        try:
            os.replace(path + ".new", path)
            break
        except PermissionError:         # Windows, while the peer reads it
            time.sleep(0.001)
elif what == "stamp":
    print(os.stat(path).st_mtime_ns if os.path.exists(path) else 0)
elif what == "fail":
    print("no\\x1b such key", file=sys.stderr)
    sys.exit(3)
elif what == "hang":
    time.sleep(30)
elif what == "flood":
    while True:
        sys.stdout.write("x" * 65536)
elif what == "leave":                   # something that keeps the output open
    import subprocess
    subprocess.Popen([sys.executable, "-c", "import time; time.sleep(3)"])
elif what == "linger":                  # is done with its output, but doesn't end
    os.close(1)
    time.sleep(30)
elif what == "echo":
    print("got " + sys.stdin.read())
elif what == "garble":
    sys.stderr.buffer.write(b"\\xff" * 5000)
    sys.exit(1)
elif what == "deaf":
    pass
'''


def folder():
    return os.path.realpath(tempfile.mkdtemp(prefix="cs_via_"))


def slot():
    return os.path.join(folder(), "slot")


def tool():
    path = os.path.join(folder(), "tool.py")
    with open(path, "w") as fh:
        fh.write(TOOL)

    def cmd(what, arg="x"):
        return f'cmd:"{sys.executable}" "{path}" {what} "{arg}"'
    return cmd


def put(path, data):
    with open(path, "wb") as fh:
        fh.write(data)


def content(path):
    with open(path, "rb") as fh:
        return fh.read()


# -- a file ----------------------------------------------------------------------
def test_file():
    path = slot()
    t = ViaTransport("file:" + path)
    assert (t.name, t.poll, t.same_slot) == ("file", 0.005, True)
    assert t.read() is None                     # not there yet
    seen = t.token()
    t.write(FRAME)
    assert t.read() == FRAME and t.token() != seen
    put(path, b"")
    assert t.read() is None                     # someone is about to write it
    put(path, b"\xff\xfe other \n")
    assert "other" in t.read()
    assert os.listdir(os.path.dirname(path)) == ["slot"]
    assert clipstream.ViaTransport is ViaTransport


def test_token_of_a_file():
    path = slot()
    now = 100.0
    with mock.patch.object(via, "time", mock.Mock(monotonic=lambda: now)):
        t = ViaTransport("file:" + path)
        seen = t.token()
        for text in (FRAME, FRAME, FRAME + "\n"):       # also if it is the same
            t.write(text)
            assert t.token() != seen
            seen = t.token()
            now += 0.4
            assert t.token() == seen
            now = round(now + 0.6)
            assert t.token() != seen            # in case the time can't be trusted
            seen = t.token()


def test_what_cannot_be_a_slot():
    where = folder()
    assert "no such folder" in str(raises(TransportError, ViaTransport, f"file:{where}/no/slot"))
    assert "not a file" in str(raises(TransportError, ViaTransport, f"file:{where}"))
    path = os.path.join(where, "thesis.txt")
    for precious in (b"years of work", b"x" * 100):
        put(path, precious)
        assert "would be lost" in str(raises(TransportError, ViaTransport, "file:" + path))
        other = "file:" + os.path.join(where, "slot")
        assert "would be lost" in str(raises(TransportError, ViaTransport, other, "file:" + path))
        ViaTransport("file:" + path, other)     # we would only read it
        assert content(path) == precious
    for fine in (b"", FRAME.encode(), b"CS2:an older version"):
        put(path, fine)
        ViaTransport("file:" + path)
    if not WINDOWS:
        os.symlink(path, os.path.join(where, "link"))
        assert "is a link" in str(raises(TransportError, ViaTransport, f"file:{where}/link"))


def test_too_much_in_a_file():
    path = slot()
    t = ViaTransport("file:" + path)
    with mock.patch.object(via, "MAX_TEXT", len(FRAME)):
        t.write(FRAME)
        assert t.read() == FRAME
        t.write(FRAME + "x")
        assert t.read() == ""                   # it isn't a frame, whatever it is
        if not WINDOWS:
            os.truncate(path, 1 << 40)          # takes no space there, but would fill the memory
            assert t.read() == ""


def test_largest_frame_fits():
    from clipstream.secure import Cipher
    from clipstream.stream import MAX_MTU
    size = len(Frame(flags=F_DATA).pack(Cipher(b"x"))) + (MAX_MTU + 2) * 4 // 3 + 4
    assert size < via.MAX_TEXT


def test_file_that_is_in_use():
    """As on Windows, while the other side reads or replaces it."""
    t = ViaTransport("file:" + slot())
    for name, call in (("open", t.read), ("replace", lambda: t.write(FRAME))):
        with mock.patch.object(os, name, side_effect=OSError(errno.EIO, "in use")):
            assert "in use" in str(raises(TransportBusy, call))
    assert t.read() is None and os.listdir(os.path.dirname(t._in.path)) == []


def test_named_pipe_does_not_block_us():
    if WINDOWS:
        return
    path = slot()
    t = ViaTransport("file:" + path)
    os.mkfifo(path)
    t0 = time.monotonic()
    assert t.read() == ""
    with mock.patch.object(os, "replace", side_effect=PermissionError(errno.EPERM, "not yours")):
        raises(TransportBusy, t.write, FRAME)
    assert time.monotonic() - t0 < 1


# -- a file that several users share ----------------------------------------------
def access(path):
    return stat.S_IMODE(os.stat(path).st_mode)


def test_other_users_can_read_a_new_slot():
    if WINDOWS:
        return
    path = slot()
    old = os.umask(0o022)
    try:
        ViaTransport("file:" + path).write(FRAME)
        assert access(path) == 0o644
        for mode in (0o666, 0o600, 0o660):      # and it stays as someone has made it
            os.chmod(path, mode)
            t = ViaTransport("file:" + path)
            t.write(FRAME)
            t.write(FRAME)
            assert access(path) == mode
    finally:
        os.umask(old)


def test_group_of_a_shared_slot_is_kept():
    """Or the other side, which may only read it as a member of that group, no longer could."""
    if WINDOWS:
        return
    path = slot()
    put(path, FRAME.encode())
    t = ViaTransport("file:" + path)
    calls = []
    mode, group = t._in._access
    t._out._access = mode, group + 1
    with mock.patch.object(os, "chown", lambda *args: calls.append(args)):
        t.write(FRAME)
    assert [args[1:] for args in calls] == [(-1, group + 1)]
    assert os.path.dirname(calls[0][0]) == os.path.dirname(path) and calls[0][0] != path
    with mock.patch.object(os, "chown", side_effect=OSError(errno.EINVAL, "no such group")):
        assert "no such group" in str(raises(TransportBusy, t.write, FRAME))


def test_slot_that_may_be_written_but_not_replaced():
    """The file of another user in /tmp, or one in a folder that isn't ours."""
    if WINDOWS:
        return
    path = slot()
    put(path, b"CS3:" + b"x" * 1000)
    t = ViaTransport("file:" + path)
    denied = PermissionError(errno.EPERM, "not yours")
    with mock.patch.object(os, "replace", side_effect=denied):
        inode = os.stat(path).st_ino
        t.write(FRAME)
        assert content(path) == FRAME.encode() and os.stat(path).st_ino == inode
        assert os.listdir(os.path.dirname(path)) == ["slot"]
        os.unlink(path)
        assert "not yours" in str(raises(TransportBusy, t.write, FRAME))    # there is none
        assert not os.path.exists(path)
        precious = path + ".precious"
        put(precious, b"data")
        os.symlink(precious, path)              # by another user, later
        raises(TransportBusy, t.write, FRAME)
        raises(TransportBusy, t.read)
        assert content(precious) == b"data"

    if os.geteuid() == 0:
        return                                  # may do anything
    os.unlink(path)
    put(path, FRAME.encode())
    os.chmod(os.path.dirname(path), 0o555)
    try:
        ta, tb = ViaTransport("file:" + path), ViaTransport("file:" + path)
        one_way(ta, tb, rand_bytes(300_000), mtu=65536)
        os.chmod(path, 0o444)
        assert "can't write" in str(raises(TransportBusy, ta.write, FRAME))
    finally:
        os.chmod(os.path.dirname(path), 0o755)


# -- commands ----------------------------------------------------------------------
def test_commands():
    path, cmd = slot(), tool()
    t = ViaTransport(cmd("get", path), cmd("set", path))
    assert (t.name, t.poll, t.same_slot, t.token()) == ("cmd", 0.03, False, None)
    assert t.read() is None
    t.write(FRAME)
    assert t.read() == FRAME                    # without the line end that it adds
    assert t.token() is None

    t = ViaTransport(cmd("get", path), cmd("set", path), cmd("stamp", path))
    with mock.patch.object(via.time, "monotonic", return_value=100.0):
        seen = t._in.RECHECK, t._in._token._output(100)
    assert seen[1] == str(os.stat(path).st_mtime_ns).encode() + os.linesep.encode()


def test_token_of_a_command():
    t = ViaTransport("cmd:in", "cmd:out", "cmd:stamp")
    now, says = 100.0, b"7\n"
    t._in._token._output = lambda limit: says
    with mock.patch.object(via, "time", mock.Mock(monotonic=lambda: now)):
        seen = t.token()
        now += 1.9
        assert t.token() == seen
        now += 0.2
        assert t.token() != seen                # in case it is stuck
        seen = t.token()
        says = b"8\n"
        assert t.token() != seen
        for useless in (b"", b"x" * 1025):      # then the text has to be compared
            says = useless
            assert t.token() is None


def test_commands_that_fail():
    cmd = tool()
    failing = ViaTransport(cmd("fail"), cmd("fail"), cmd("fail"))
    for call in (failing.read, lambda: failing.write(FRAME), failing.token):
        for _ in range(2):                      # what it said before is not repeated
            said = str(raises(TransportBusy, call))
            assert said.endswith("exited with status 3: no  such key"), said
            assert said.startswith(os.path.basename(sys.executable) + " exited"), said
    quiet = ViaTransport(cmd("get"), f'cmd:"{sys.executable}" -c "raise SystemExit(4)"')
    assert str(raises(TransportBusy, quiet.write, FRAME)).endswith("exited with status 4")

    missing = ViaTransport("cmd:/nowhere/tool --password secret", "cmd:/nowhere/tool")
    for call in (missing.read, lambda: missing.write(FRAME)):
        e = raises(TransportError, call)
        assert not isinstance(e, TransportBusy) and str(e).startswith("can't run tool: ")


def test_long_or_garbled_complaints():
    cmd = tool()
    said = str(raises(TransportBusy, ViaTransport(cmd("garble"), "cmd:x").read))
    assert said.endswith("exited with status 1: " + "\ufffd" * via.MAX_COMPLAINT)


def test_commands_do_not_get_at_our_standard_files():
    """With `pipe`, those are the data."""
    code = f"""if True:
        import sys
        sys.path.insert(0, {PROJECT!r})
        from clipstream.via import ViaTransport
        t = ViaTransport({tool()("echo")!r}, {tool()("echo")!r})
        t.write("frame")
        assert t.read() == "got ", t.read()
        assert sys.stdin.read() == "data"
        print("output")"""
    p = subprocess.run([sys.executable, "-c", code], input="data", capture_output=True,
                       text=True, timeout=20)
    assert (p.returncode, p.stdout, p.stderr) == (0, "output\n", ""), p


def test_we_can_end_while_a_command_hangs():
    code = f"""if True:
        import sys
        sys.path.insert(0, {PROJECT!r})
        from clipstream import via
        via.COMMAND_TIMEOUT = 0.5
        try:
            via.ViaTransport({tool()("leave")!r}, "cmd:x").read()
        except via.TransportBusy:
            print("busy")"""
    t0 = time.monotonic()
    p = subprocess.run([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True, timeout=20)
    assert p.stdout == "busy\n" and time.monotonic() - t0 < 2.5


def test_commands_that_hang():
    cmd = tool()
    t = ViaTransport(cmd("hang"), cmd("hang"), cmd("hang"))
    leaving = ViaTransport(cmd("leave"), cmd("deaf"))
    lingering = ViaTransport(cmd("linger"), cmd("deaf"))
    with mock.patch.object(via, "COMMAND_TIMEOUT", 0.5):
        t0 = time.monotonic()
        for call in (t.read, lambda: t.write(FRAME), t.token, leaving.read, lingering.read):
            assert "did not respond" in str(raises(TransportBusy, call))
        assert 2.4 < time.monotonic() - t0 < 3.6
    leaving.write("x" * 1_000_000)              # it isn't read, but it did succeed


def test_command_that_prints_too_much():
    with mock.patch.object(via, "MAX_TEXT", 100_000):
        t0 = time.monotonic()
        assert ViaTransport(tool()("flood"), "cmd:x").read() == ""
        assert time.monotonic() - t0 < 4


def test_command_line():
    if not WINDOWS:
        made = ViaTransport("cmd:a 'b c' \"d\\\"e\" $HOME|x", "cmd:b")
        assert made._in._command == ["a", "b c", 'd"e', "$HOME|x"]      # there is no shell
        assert "quotation" in str(raises(ValueError, ViaTransport, "cmd:a 'b", "cmd:b"))
        assert "quotation" in str(raises(ValueError, via.parse, "cmd:a 'b"))
        assert via.parse("file:it's") == ("file", "it's")
    for wrong in ("", "x", "/shared/slot", "http://x", "FILE:x"):
        assert "must start with" in str(raises(ValueError, ViaTransport, wrong))
    for wrong in ("file:", "cmd: "):
        assert "nothing after" in str(raises(ValueError, ViaTransport, wrong))
    assert "different commands" in str(raises(ValueError, ViaTransport, "cmd:a"))
    for source, token in (("cmd:a", "file:x"), ("file:x", "cmd:a")):
        assert "only for commands" in str(raises(ValueError, ViaTransport, source, "cmd:b", token))


# -- one slot or two ---------------------------------------------------------------
def test_which_are_the_same_slot():
    where = folder()
    a, b = f"file:{where}/a", f"file:{where}/b"
    assert ViaTransport(a).same_slot and ViaTransport(a, a).same_slot
    assert ViaTransport(a, f"file:{where}/../{os.path.basename(where)}/a").same_slot
    assert not ViaTransport(a, b).same_slot
    assert not ViaTransport(a, "cmd:x").same_slot and not ViaTransport("cmd:x", a).same_slot
    assert [ViaTransport(*x).name for x in ((a, b), (a, "cmd:x"), ("cmd:x", a))] == \
        ["file", "file/cmd", "cmd/file"]
    if not WINDOWS:
        os.symlink(where, where + ".link")
        assert ViaTransport(a, f"file:{where}.link/a").same_slot
    assert Transport.same_slot                  # what existing ones are


class Two(Transport):
    """Reads one slot and writes another, if they are."""

    def __init__(self, source, target, tokens=True, same=False):
        self._in, self._out = Slot(source, tokens=tokens), Slot(target)
        self.read, self.token, self.write = self._in.read, self._in.token, self._out.write
        self.same_slot = same

    @property
    def writes(self):
        return self._out.writes


def test_frame_that_arrives_as_we_write_is_not_missed():
    theirs = Frame(flags=F_ACK, src=1, session=7, tx=1)
    for tokens in (True, False):
        mine, other = SharedSlot(), SharedSlot()
        link = FrameLink(Two(mine, other, tokens), ROLE_ACTIVE, None, 15)
        assert link.read() is None
        mine.write(theirs.pack())               # after we have looked, but before we write
        assert link.write(Frame(flags=F_ACK, session=7, tx=1))
        assert link.read().tx == 1, tokens
        assert link.write(Frame(flags=F_ACK, session=7, tx=2))
        assert link.read() is None, tokens      # not the same one again


def test_own_frame_in_what_turns_out_to_be_one_slot():
    slot = SharedSlot()
    for tokens in (True, False):
        link = FrameLink(Two(slot, slot, tokens), ROLE_ACTIVE, None, 15)
        assert link.write(Frame(flags=F_ACK, session=7, tx=1))
        assert link.read() is None and not link.take_clobbered()
        slot.write("copied")
        assert link.read() is None and link.take_clobbered()


def test_transfers_over_one_slot_or_two():
    data = rand_bytes(200_000)
    for tokens in (True, False):
        for two in (True, False):
            a, b = SharedSlot(), SharedSlot()
            if not two:
                b = a                           # but the transport doesn't know
            ta, tb = Two(a, b, tokens), Two(b, a, tokens)
            one_way(ta, tb, data, mtu=16384)
            one_way(tb, ta, data, mtu=16384)    # and with the last frame still there
            plain = Slot(SharedSlot(), tokens=tokens), Slot(None)
            plain[1].slot, plain[1].tokens = plain[0].slot, tokens
            one_way(*plain, data, mtu=16384)
            assert ta.writes + tb.writes < 2.6 * (plain[0].writes + plain[1].writes) + 10


def test_requests_do_not_wait_for_a_retransmission():
    """That is how a frame that was missed would show."""
    for tokens in (True, False):
        a, b = SharedSlot(), SharedSlot()
        ends = Two(a, b, tokens), Two(b, a, tokens)
        x, y = connect(*ends, rtx_base=5, rtx_cap=5)
        t0 = time.monotonic()
        for _ in range(100):
            x.send(b"q")
            y.send(b"r")                        # both at once
            assert x.recv_exact(1, 4) == b"r" and y.recv_exact(1, 4) == b"q"
        assert time.monotonic() - t0 < 4
        x.abort(); y.abort()


def test_transfers_over_files_and_commands():
    where, cmd = folder(), tool()
    a, b = os.path.join(where, "a"), os.path.join(where, "b")
    data = rand_bytes(400_000)
    for near, far in (
            (("file:" + a,), ("file:" + a,)),
            (("file:" + a, "file:" + b), ("file:" + b, "file:" + a)),
            ((cmd("get", a), cmd("set", a)), ("file:" + a,)),
            ((cmd("get", a), cmd("set", b), cmd("stamp", a)), ("file:" + b, cmd("set", a)))):
        with contextlib.suppress(FileNotFoundError):
            os.unlink(a)
        one_way(ViaTransport(*near), ViaTransport(*far), data, mtu=65536, rtx_base=0.5)


def test_stuck_token_only_costs_time():
    class Stuck(Two):
        """Its count stands still, but changes now and then in any case"""

        def __init__(self, *slots):
            super().__init__(*slots)
            self.token = lambda: int(time.monotonic() / 0.05)

    a, b = SharedSlot(), SharedSlot()
    one_way(Stuck(a, b), Stuck(b, a), rand_bytes(100_000), mtu=16384)


def test_foreign_content():
    path = slot()
    t = ViaTransport("file:" + path)
    a, b = connect(t, ViaTransport("file:" + path), **FAST)
    for junk in (b"hello", b"", b"CS3:AAAA", bytes(1000), b"CS3:" + b"A" * 5_000_000):
        for _ in range(100):                    # Windows, while the other side has it open
            with contextlib.suppress(PermissionError):
                put(path, junk)
                break
            time.sleep(0.005)
        a.send(b"ping")
        assert b.recv_exact(4, 10) == b"ping", junk[:10]
    with contextlib.suppress(PermissionError):
        os.unlink(path)
    b.send(b"pong")
    assert a.recv_exact(4, 10) == b"pong"
    a.abort(); b.abort()


def test_folder_that_goes_away_is_reported():
    if WINDOWS:
        return  # it can't, while we use it
    path = slot()
    a, b = connect(*(ViaTransport("file:" + path) for _ in "ab"), io_timeout=0.3)
    shutil.rmtree(os.path.dirname(path))
    a.send(b"x")
    wait_for(lambda: a._dead(), 5)
    assert "can't write" in str(raises(clipstream.ConnectionError, a.recv, timeout=1))
    b.abort()


# -- the command line ------------------------------------------------------------
def cli(where, *args, **popen):
    env = dict(os.environ, CLIPSTREAM_TEST_CLIP=os.path.join(where, "clipboard"))
    return subprocess.Popen(
        [sys.executable, os.path.join(os.path.dirname(_util.__file__), "_file_clipboard_cli.py"),
         *args], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, **popen)


def test_command_line_tool():
    where, cmd = folder(), tool()
    a, b = os.path.join(where, "a"), os.path.join(where, "b")
    source = os.path.join(where, "data.bin")
    put(source, rand_bytes(300_000))
    runs = (("file", ["--via", "file:" + a], ["--via", "file:" + a]),
            ("cmd/file", ["--via-in", cmd("get", b), "--via-out", "file:" + a,
                          "--via-token", cmd("stamp", b)],
             ["--via-in", "file:" + a, "--via-out", "file:" + b]))
    for i, (name, near, far) in enumerate(runs):
        out = os.path.join(where, f"out{i}")
        r = cli(where, "recv", "--dest", out, *far)
        s = cli(where, "send", source, *near)
        for p in (s, r):
            said = p.communicate(timeout=20)[0]
            assert p.returncode == 0, said
            assert p is r or f"backend={name} " in said, said
        assert content(os.path.join(out, "data.bin")) == content(source)
    assert not os.path.exists(os.path.join(where, "clipboard"))

    p = cli(where, "recv", "--via", f"file:{where}/no/slot")
    assert "error: no such folder" in p.communicate(timeout=20)[0] and p.returncode == 1


def test_no_helpers_are_left():
    """Each look at a command starts a process and a thread."""
    path, cmd = slot(), tool()
    t = ViaTransport(cmd("get", path), cmd("set", path), cmd("stamp", path))
    before = threading.active_count()
    for _ in range(5):
        t.write(FRAME)
        assert t.token() and t.read() == FRAME
    assert threading.active_count() <= before


if __name__ == "__main__":
    main(globals())
