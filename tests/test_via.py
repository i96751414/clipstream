"""A file or commands instead of the clipboard."""
import contextlib
import errno
import io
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
from clipstream import command, via
from clipstream.encoding import BASE64, looks_like_frame
from clipstream.frame import F_ACK, Frame, ROLE_ACTIVE
from clipstream.link import FrameLink
from clipstream.transport import Holds, Transport, TransportBusy, TransportError
from clipstream.via import ViaTransport

WINDOWS = sys.platform == "win32"
PROJECT = os.path.dirname(os.path.dirname(via.__file__))
FRAME = Frame(flags=F_ACK, tx=1).pack()
TEXT = Frame(flags=F_ACK, tx=1).pack(encoding=BASE64)

TOOL = '''
import os, sys, time
what, path = sys.argv[1:3]
if what == "get":                       # like redis-cli, adds a line end
    try:
        with open(path, "rb") as fh:
            held = fh.read()
    except OSError:
        held = b""
    sys.stdout.buffer.write(held + os.linesep.encode())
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
    for _ in range(500):                # not for ever, or a mistake would fill the memory
        sys.stdout.write("x" * 65536)
elif what == "leave":                   # something that keeps the output open
    import subprocess
    subprocess.Popen([sys.executable, "-c", "import time; time.sleep(3)"],
                     start_new_session=True)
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
elif what == "slow":
    time.sleep(2)
    open(path, "w").close()
elif what in ("later", "later-hang"):   # starts something that goes on without it
    import subprocess
    subprocess.Popen([sys.executable, "-c", "import sys, time; time.sleep(1);"
                      "open(sys.argv[1], 'w').close()", path], stdin=subprocess.DEVNULL,
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if what == "later-hang":
        time.sleep(30)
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
    assert t.read() == b"\xff\xfe other \n"
    assert os.listdir(os.path.dirname(path)) == ["slot"]
    assert clipstream.ViaTransport is ViaTransport


def test_token_of_a_file():
    path = slot()
    now = 100.0
    with mock.patch.object(via, "time", mock.Mock(monotonic=lambda: now)):
        t = ViaTransport("file:" + path)
        seen = t.token()
        for text in (FRAME, FRAME, FRAME + b"\n"):       # also if it is the same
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
    for precious in (b"years of work", b"x" * 100, b" \n"):
        put(path, precious)
        assert "would be lost" in str(raises(TransportError, ViaTransport, "file:" + path))
        other = "file:" + os.path.join(where, "slot")
        assert "would be lost" in str(raises(TransportError, ViaTransport, other, "file:" + path))
        ViaTransport("file:" + path, other)     # we would only read it
        assert content(path) == precious
    for fine in (b"", FRAME, b"CS2:another version"):
        put(path, fine)
        ViaTransport("file:" + path)
    if not WINDOWS:
        os.symlink(path, os.path.join(where, "link"))
        assert "is a link" in str(raises(TransportError, ViaTransport, f"file:{where}/link"))


def test_file_that_we_cannot_read_is_not_replaced():
    """We can't tell what it holds."""
    path = slot()
    put(path, b"years of work")
    denied = PermissionError(errno.EACCES, "not for you")
    with mock.patch.object(os, "open", side_effect=denied):
        said = str(raises(TransportError, ViaTransport, "file:" + path))
    assert "not for you" in said and "would be lost" in said, said
    assert content(path) == b"years of work"
    if not WINDOWS and os.geteuid():
        os.chmod(path, 0o200)
        raises(TransportError, ViaTransport, "file:" + path)
        raises(TransportError, ViaTransport, f"file:{path}.other", "file:" + path)

    put(path + ".slot", FRAME)         # Windows, while the peer replaces it
    real, left = os.open, [denied] * 3

    def busy(*args):
        if left:
            raise left.pop()
        return real(*args)
    with mock.patch.object(os, "open", busy):
        ViaTransport(f"file:{path}.slot")


def test_slot_that_becomes_a_folder():
    if WINDOWS:
        return
    path = slot()
    t = ViaTransport("file:" + path)
    os.mkdir(path)
    free = os.dup(0)
    os.close(free)
    for _ in range(5):
        assert t.read() == b""
        assert "can't write" in str(raises(TransportBusy, t.write, FRAME))
    after = os.dup(0)
    os.close(after)
    assert after == free                        # nothing was left open
    assert os.listdir(os.path.dirname(path)) == ["slot"]


def test_part_of_a_file():
    path = slot()
    t = ViaTransport("file:" + path)
    t.write(FRAME)
    size = len(FRAME)
    assert t.read() == t.read(size) == t.read(size + 1) == FRAME
    assert t.read(5) == t.read(5) == FRAME[:5]  # always from the beginning
    with mock.patch.object(via.command, "read_from", return_value=b"CS1:B:") as read:
        ViaTransport("file:" + path)            # to see what it holds, the start is enough
        assert read.call_args.args[1] < 2000
    put(path, FRAME + b"\r\n")                  # by a command of the other side
    assert t.read(size) == FRAME and Frame.unpack(t.read()).tx == 1


def test_large_file_that_is_no_frame():
    path = slot()
    for text in ("a log\n" * 50_000, "\n" * 100_000 + "a log"):  # it must not seem empty
        with open(path, "w", newline="") as fh:
            fh.write(text)
        assert "something else" in str(raises(TransportError, ViaTransport, "file:" + path))
        assert content(path) == text.encode()
    os.remove(path)
    t = ViaTransport("file:" + path)
    frames = FrameLink(t, ROLE_ACTIVE, None, 5)
    with open(path, "w", newline="") as fh:
        fh.write(text)
    assert frames.read() is None and frames.take_clobbered()
    assert t.read(50) == b"\n" * 50 and t.read() == text.encode()


def test_file_that_is_in_use():
    """As on Windows, while the other side reads or replaces it."""
    t = ViaTransport("file:" + slot())
    for name, call in (("open", t.read), ("replace", lambda: t.write(FRAME))):
        with mock.patch.object(os, name, side_effect=OSError(errno.EIO, "in use")):
            assert "in use" in str(raises(TransportBusy, call))
    assert t.read() is None and os.listdir(os.path.dirname(t._in.path)) == []
    t.write(FRAME)
    with mock.patch.object(os, "replace", side_effect=OSError(errno.EIO, "in use")):
        raises(TransportBusy, t.write, FRAME + b"x")
    assert t.read() == FRAME                    # only written in place if it has to be


def test_write_gets_its_turn_while_the_file_is_read():
    """On Windows, a file can't be replaced while someone has it open. If the other side reads it
    most of the time, a single try would nearly always fail, and it would take us for gone."""
    path, stop, reading = slot(), threading.Event(), threading.Lock()
    t = ViaTransport("file:" + path)
    t.write(FRAME)
    real = os.replace

    def replace(new, old):
        if not reading.acquire(blocking=False):
            raise PermissionError(errno.EACCES, "in use")
        real(new, old)
        reading.release()

    def peer():
        while not stop.is_set():
            with reading:
                if WINDOWS:
                    with contextlib.suppress(PermissionError), open(path, "rb"):
                        time.sleep(0.02)
                else:
                    time.sleep(0.02)
            time.sleep(0.005)

    reader = threading.Thread(target=peer)
    reader.start()
    try:
        with contextlib.nullcontext() if WINDOWS else mock.patch.object(os, "replace", replace), \
                mock.patch.object(via.sys, "platform", "win32"):
            failed = 0
            for i in range(20):
                try:
                    t.write(FRAME + b"%d" % i)
                except TransportBusy:
                    failed += 1
    finally:
        stop.set()
        reader.join()
    assert failed <= 2, failed


def test_file_that_stays_in_use_is_not_waited_for_long():
    t, start = ViaTransport("file:" + slot()), 100.0
    for platform, error, patient in (("win32", errno.EACCES, True), ("win32", errno.EIO, False),
                                     ("linux", errno.EACCES, False)):   # won't get better
        now, refused = start, OSError(error, "in use")

        def sleep(seconds):
            nonlocal now
            now += seconds

        def monotonic():
            sleep(1e-6)                         # or it would never end without a sleep
            return now

        clock = mock.Mock(monotonic=monotonic, sleep=sleep)
        with mock.patch.object(via.sys, "platform", platform), \
                mock.patch.object(via, "time", clock), \
                mock.patch.object(os, "replace", side_effect=refused) as tried, \
                mock.patch.object(t._out, "_overwrite", side_effect=refused):
            assert "in use" in str(raises(TransportBusy, t.write, FRAME))
        assert now - start < 0.2, (platform, error)
        assert 20 < tried.call_count < 200 if patient else tried.call_count == 1, (platform, error)


def test_named_pipe_does_not_block_us():
    if WINDOWS:
        return
    path = slot()
    t = ViaTransport("file:" + path)
    os.mkfifo(path)
    t0 = time.monotonic()
    assert t.read() == b""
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
    put(path, FRAME)
    os.chmod(path, 0o640)
    t = ViaTransport("file:" + path)
    calls, (_, me, group) = [], t._out._access
    t._out._access = 0o640, me, group + 1
    with mock.patch.object(os, "fchown", lambda *args: calls.append(args)):
        t.write(FRAME)
    [(fd, *who)] = calls
    assert who == [-1, group + 1] and isinstance(fd, int) and access(path) == 0o640


def test_slot_of_a_group_that_we_are_not_in():
    """As after a session of another user. We can still replace it, but our own group must not
    get what that one was allowed, and that one not more than before."""
    if WINDOWS:
        return
    path = slot()
    for was, now in ((0o644, 0o644), (0o664, 0o644), (0o660, 0o600), (0o666, 0o666),
                     (0o604, 0o600)):
        for why in (errno.EPERM, errno.EINVAL):         # the second is for one that a
            put(path, FRAME)                   # container can't express
            os.chmod(path, was)
            t = ViaTransport("file:" + path)
            t._out._access = was, os.getuid(), t._out._access[2] + 1
            with mock.patch.object(os, "fchown", side_effect=OSError(why, "no")):
                t.write(FRAME)
            assert access(path) == now, oct(was)
            os.unlink(path)


def test_owner_is_kept_if_we_may():
    """Or root would lock out the user whose slot only that one can read."""
    if WINDOWS:
        return
    path = slot()
    put(path, FRAME)
    t = ViaTransport("file:" + path)
    mode, me, group = t._out._access
    t._out._access = mode, me + 1, group
    for error in (None, OSError(errno.EPERM, "only root may")):
        with mock.patch.object(os, "fchown", side_effect=error) as fchown:
            t.write(FRAME)
        [(fd, *who)] = [call.args for call in fchown.mock_calls]
        assert who == [me + 1, -1] and isinstance(fd, int)
        assert access(path) == mode


def test_drive_without_permissions():
    """Some show the same ones for every file, and refuse to change any."""
    if WINDOWS:
        return

    class Shown:
        def __init__(self, real, mode):
            self._real, self.st_mode = real, stat.S_IFMT(real.st_mode) | mode

        def __getattr__(self, name):
            return getattr(self._real, name)

    def shows(real, mode):
        return lambda *args, **kw: Shown(real(*args, **kw), mode)

    path = slot()
    for error in (errno.EPERM, errno.ENOTSUP, errno.ENOSYS):
        for new_ones, in_place in ((0o777, False), (0o700, True)):
            put(path, FRAME)
            with (mock.patch.object(os, "stat", shows(os.stat, 0o777)),
                  mock.patch.object(os, "fstat", shows(os.fstat, new_ones)),
                  mock.patch.object(os, "fchmod", side_effect=OSError(error, "can't"))):
                t = ViaTransport("file:" + path)
                before = os.stat(path).st_ino
                t.write(FRAME + b"x")
                assert t.read() == FRAME + b"x"
                assert (os.stat(path).st_ino == before) == in_place, (error, new_ones)
            assert os.listdir(os.path.dirname(path)) == ["slot"]


def test_only_the_slot_gets_its_permissions():
    """Whoever can write to the folder can put a link to another file in place of ours."""
    if WINDOWS:
        return
    path, victim = slot(), slot()
    put(path, FRAME)
    os.chmod(path, 0o6777)
    t = ViaTransport("file:" + path)
    put(victim, b"secret")
    os.chmod(victim, 0o600)
    where, swapped = os.path.dirname(path), []

    def then(real):
        def call(*args, **kw):
            for name in os.listdir(where):
                new = os.path.join(where, name)
                if name.endswith(".tmp") and not os.path.islink(new):
                    os.unlink(new)
                    os.symlink(victim, new)
                    swapped.append(name)
            return real(*args, **kw)
        return call
    with mock.patch.multiple(os, stat=then(os.stat), fstat=then(os.fstat)):
        t.write(FRAME)
    assert swapped and access(victim) == 0o600

    os.unlink(path)                             # it has become the link
    put(path, FRAME)
    os.chmod(path, 0o6777)
    ViaTransport("file:" + path).write(FRAME)
    assert access(path) == 0o666                # nobody has to run it


def test_private_slot_is_never_open_to_others():
    if WINDOWS:
        return
    path, seen, stop = slot(), set(), threading.Event()
    old = os.umask(0o022)
    try:
        put(path, FRAME)
        os.chmod(path, 0o600)
        t = ViaTransport("file:" + path)

        def watch():
            while not stop.is_set():
                for name in os.listdir(os.path.dirname(path)):
                    with contextlib.suppress(FileNotFoundError):
                        seen.add(access(os.path.join(os.path.dirname(path), name)))
        watcher = threading.Thread(target=watch)
        watcher.start()
        for _ in range(5):
            t.write(b"x" * 20_000_000)
        real = os.fstat                         # from the start, as a file stays open to
                                                # whoever has opened it

        def look(fd):
            seen.add(stat.S_IMODE(real(fd).st_mode))
            return real(fd)
        with mock.patch.object(os, "fstat", look):
            t.write(FRAME)
        stop.set()
        watcher.join()
    finally:
        os.umask(old)
    assert seen == {0o600}, [oct(mode) for mode in seen]


@contextlib.contextmanager
def user(uid, gid):
    groups, old = os.getgroups(), os.umask(0o022)
    os.setgroups([])
    os.setegid(gid)
    os.seteuid(uid)
    try:
        yield
    finally:
        os.seteuid(0)
        os.setegid(0)
        os.setgroups(groups)
        os.umask(old)


def test_between_real_users():
    if WINDOWS or os.geteuid():
        print("  (only root can check this)")
        return
    os.chmod(tempfile.gettempdir(), 0o711)
    people = {"root": (0, 0), "one": (1000, 1000), "two": (1001, 1001), "colleague": (1002, 1000)}

    def at(mode):
        where = folder()
        os.chmod(where, mode)
        return os.path.join(where, "slot")

    for a in people:
        for b in people:
            path = at(0o777)
            for session in range(3):            # the file of the one before is still there
                ends = {}
                for me in (a, b):
                    with user(*people[me]):
                        ends[me] = ViaTransport("file:" + path)
                for me, peer in ((a, b), (b, a), (a, b)):
                    sent = Frame(flags=F_ACK, tx=session, payload=me.encode()).pack()
                    with user(*people[me]):
                        ends[me].write(sent)
                    with user(*people[peer]):
                        assert ends[peer].read() == sent, (a, b, session)

    for me, peer in (("one", "root"), ("root", "one")):
        path = at(0o777)                        # nobody but its owner, and root
        put(path, b"")
        os.chown(path, 1000, 1000)
        os.chmod(path, 0o600)
        ends = {}
        for name in (me, peer):
            with user(*people[name]):
                ends[name] = ViaTransport("file:" + path)
        for a, b in ((me, peer), (peer, me), (me, peer)):
            with user(*people[a]):
                ends[a].write(FRAME + a.encode())
            with user(*people[b]):
                assert ends[b].read() == FRAME + a.encode()
            assert access(path) == 0o600

    path = at(0o1777)                           # like /tmp
    put(path, b"")
    os.chmod(path, 0o666)
    for me in ("one", "two", "root", "one"):
        with user(*people[me]):
            ViaTransport("file:" + path).write(FRAME)
        with user(*people["two"]):
            assert ViaTransport("file:" + path).read() == FRAME

    path = at(0o777)                            # not for others, although they could replace it
    put(path, b"years of work")
    os.chown(path, 1000, 1000)
    os.chmod(path, 0o600)
    for me in ("two", "colleague"):
        with user(*people[me]):
            assert "would be lost" in str(raises(TransportError, ViaTransport, "file:" + path))
    assert content(path) == b"years of work"


def test_slot_that_may_be_written_but_not_replaced():
    """The file of another user in /tmp, or one in a folder that isn't ours."""
    if WINDOWS:
        return
    path = slot()
    put(path, b"CS1:B:" + b"x" * 1000)
    t = ViaTransport("file:" + path)
    denied = PermissionError(errno.EPERM, "not yours")
    with mock.patch.object(os, "replace", side_effect=denied):
        inode = os.stat(path).st_ino
        t.write(FRAME)
        assert content(path) == FRAME and os.stat(path).st_ino == inode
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
        os.unlink(path)
        os.link(precious, path)
        assert "not yours" in str(raises(TransportBusy, t.write, FRAME))
        assert content(precious) == b"data"

    if os.geteuid() == 0:
        return                                  # may do anything
    os.unlink(path)
    put(path, FRAME)
    os.chmod(os.path.dirname(path), 0o555)
    try:
        ta, tb = ViaTransport("file:" + path), ViaTransport("file:" + path)
        one_way(ta, tb, rand_bytes(300_000), mtu=65536)
        os.chmod(path, 0o444)
        assert "can't write" in str(raises(TransportBusy, ta.write, FRAME))
    finally:
        os.chmod(os.path.dirname(path), 0o755)


@contextlib.contextmanager
def only_in_place(look):
    """The file can't be replaced. Calls ``look`` after each change to it, also halfway through."""
    class Watched(io.FileIO):
        def write(self, data):
            half = len(data) // 2
            for part in (data[:half], data[half:]):
                super().write(part)
                look()
            return len(data)

        def truncate(self, size=None):
            done = super().truncate(size)
            look()
            return done

    denied = PermissionError(errno.EPERM, "not yours")
    with mock.patch.object(os, "replace", side_effect=denied), \
            mock.patch.object(via, "open", create=True,
                              new=lambda fd, mode: (Watched if mode == "wb" else open)(fd, mode)):
        yield


def frame_of(size, tx):
    return Frame(flags=F_ACK, tx=tx, payload=rand_bytes(size)).pack()


def test_answer_to_a_frame_written_in_place_stays():
    """The peer may answer as soon as it can read the new frame. Whatever the sizes, we must
    not change the file after that."""
    if WINDOWS:
        return
    for old, new, answer in ((5000, 100, 3000), (3000, 5000, 6000), (100, 100, 100)):
        path, reply, answered = slot(), frame_of(answer, 3), []
        ours, peer = ViaTransport("file:" + path), ViaTransport("file:" + path)
        ours.write(frame_of(old, 1))

        def look(peer=peer, path=path, reply=reply, answered=answered):
            seen = Frame.unpack(peer.read() or b"")
            if seen is not None and seen.tx == 2:
                put(path, reply)
                answered.append(True)

        with only_in_place(look):
            ours.write(frame_of(new, 2))
        assert answered == [True] and content(path) == reply


def test_frame_written_in_place_is_noticed():
    """If the peer has seen a part of it, it must see that there is more now. The time of the
    file doesn't always tell: it is set when a write starts, and may be coarse."""
    if WINDOWS:
        return
    new = frame_of(3000, 2)
    for old in (b"", frame_of(100, 1), frame_of(3000, 1), frame_of(5000, 1)):
        path, seen = slot(), []
        put(path, old)
        ours, peer = ViaTransport("file:" + path), ViaTransport("file:" + path)

        def look(path=path, peer=peer, seen=seen):
            os.utime(path, (1, 1))
            seen.append((peer.token(), peer.read()))

        with only_in_place(look), mock.patch.object(via.FileSlot, "RECHECK", 1e9):
            ours.write(new)
        done, held = seen[-1]
        assert held == new
        # While it reads as nothing, `FrameLink` looks again anyway.
        parts = [token for token, held in seen if held not in (None, old, new)]
        assert parts and done not in parts, len(old)
        # Else the peer would take it for something else that has been copied.
        assert all(held is None or looks_like_frame(held) for _, held in seen), len(old)


# -- commands ----------------------------------------------------------------------
def test_commands():
    path, cmd = slot(), tool()
    t = ViaTransport(cmd("get", path), cmd("set", path))
    assert (t.name, t.poll, t.same_slot, t.token()) == ("cmd", 0.03, False, None)
    assert t.read() is None
    t.write(TEXT)
    assert content(path) == TEXT
    assert t.read() == TEXT + os.linesep.encode() and Frame.unpack(t.read()).tx == 1
    put(path, FRAME)                            # if the other side uses it as a file
    assert Frame.unpack(t.read()).tx == 1
    t.write(TEXT)
    assert t.token() is None

    t = ViaTransport(cmd("get", path), cmd("set", path), cmd("stamp", path))
    with mock.patch.object(via.time, "monotonic", return_value=100.0):
        seen = t._in.RECHECK, t._in._token._output(100)
    assert seen[1] == str(os.stat(path).st_mtime_ns).encode() + os.linesep.encode()


def test_token_of_a_command():
    t = ViaTransport("cmd:in", "cmd:out", "cmd:stamp")
    now, says = 100.0, b"7\n"
    t._in._token._output = lambda n: says[:n]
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
    # But not one that may work later. `FrameLink` tries again after this.
    with mock.patch.object(command, "run", side_effect=OSError(errno.EMFILE, "too many")):
        raises(OSError, failing.read)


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
        t.write(b"CS1:R:0000frame")
        assert t.read().rstrip() == b"got", t.read()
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
        # Not all of the large one fits in a pipe.
        for call in (t.read, lambda: t.write(b"x" * 1_000_000), t.token, leaving.read,
                     lingering.read):
            assert "did not respond" in str(raises(TransportBusy, call))
        assert 2.4 < time.monotonic() - t0 < 3.6
    with mock.patch.object(threading, "excepthook") as failed:
        leaving.write(b"x" * 1_000_000)          # it isn't read, but it did succeed
    assert not failed.called


def test_what_a_command_has_started():
    """If it succeeds, that may go on, as a program that provides a clipboard does. If it
    hangs, not: it could write an old frame later."""
    if WINDOWS:
        return  # there it does go on
    where, cmd = folder(), tool()
    before = threading.active_count()
    good, bad, worse = (os.path.join(where, name) for name in ("good", "bad", "worse"))
    ViaTransport("cmd:x", cmd("later", good)).write(FRAME)
    with mock.patch.object(via, "COMMAND_TIMEOUT", 0.5):
        raises(TransportBusy, ViaTransport("cmd:x", cmd("later-hang", bad)).write, FRAME)
        raises(TransportBusy, ViaTransport(cmd("later-hang", worse), "cmd:x").read)
    wait_for(lambda: os.path.exists(good), 10)
    time.sleep(1.2)
    assert os.listdir(where) == ["good"]
    assert threading.active_count() <= before


def test_no_command_is_left_after_close():
    cmd = tool()
    t = ViaTransport(cmd("get"), cmd("hang"), cmd("get"))
    failed = []
    with mock.patch.object(via, "COMMAND_TIMEOUT", 1.0):
        writing = threading.Thread(
            target=lambda: failed.append(raises(TransportBusy, t.write, FRAME)))
        writing.start()
        wait_for(t._out._running.locked)
        t.close()
        assert not t._out._running.locked()     # it got its time, but no more
    writing.join()
    assert failed
    for call in (t.read, t.token, lambda: t.write(FRAME)):
        assert not isinstance(raises(TransportError, call), TransportBusy)
    t.close()
    ViaTransport("file:" + slot()).close()      # has nothing to do
    with ViaTransport(cmd("get"), cmd("put")) as t:
        assert not t._in._closed and not t._out._closed
    assert t._in._closed and t._out._closed


def test_command_line_tool_leaves_no_command():
    if WINDOWS:
        return  # what the command has started goes on there
    where, cmd = folder(), tool()
    late = os.path.join(where, "late")
    code = f"""if True:
        import sys
        sys.path.insert(0, {PROJECT!r})
        from clipstream import cli, stream, via
        via.COMMAND_TIMEOUT, cli.CONNECT_TIMEOUT, stream.RST_LINGER = 1.0, 0.3, -1.8
        sys.exit(cli.main(["recv", "--dest", {where!r}, "--role", "active",
                           "--via-in", {cmd("get")!r},
                           "--via-out", {cmd("slow", late)!r}]))"""
    p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=20)
    assert p.returncode == 1 and "timed out" in p.stderr, p
    time.sleep(2.2)
    assert not os.path.exists(late)


def test_part_of_what_a_command_prints():
    path = slot()
    put(path, b"\n" * 50)
    t = ViaTransport(tool()("get", path), "cmd:x")
    assert t.read(1) == b"\n"                   # not nothing: there may be more
    assert t.read() is None and t.read(100) is None
    t = ViaTransport(tool()("flood"), "cmd:x")
    with mock.patch.object(command, "into", wraps=command.into) as into:
        assert t.read(1000) == b"x" * 1000
        assert into.call_args.args[1] == 1000   # and it doesn't get all of it first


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
def test_what_they_hold():
    a, cmd = "file:" + slot(), "cmd:x"
    for source, target, holds in ((a, a, Holds.BYTES), (cmd, a, Holds.BYTES),
                                  (a, cmd, Holds.ASCII), (cmd, cmd, Holds.ASCII)):
        assert ViaTransport(source, target).holds is holds      # where we write to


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
        slot.write(b"copied")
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
    for junk in (b"hello", b"", b"CS1:B:AAAA", bytes(1000), b"CS1:B:" + b"A" * 5_000_000):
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
        t.write(TEXT)
        assert t.token() and t.read().startswith(TEXT)
    assert threading.active_count() <= before


if __name__ == "__main__":
    main(globals())
