import contextlib
import gc
import io
import itertools
import os
import random
import socket
import sys
import tarfile
import tempfile
import threading
import time
import tracemalloc
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from _util import main, pair, raises, wait_for

from clipstream import transfer
from clipstream.stream import Connection, ConnectionError
from clipstream.transfer import send_path, recv_path
from clipstream.transport import InMemoryTransport, SharedSlot


def _pair(**kw):
    slot = SharedSlot()
    opts = dict(mtu=4096, poll=0.0005, rtx_base=0.02, rtx_cap=0.5)
    opts.update(kw)
    a = Connection(InMemoryTransport(slot), active=True, **opts)
    b = Connection(InMemoryTransport(slot), active=False, **opts)
    a.start(); b.start()
    a.connect(timeout=15); b.connect(timeout=15)
    return a, b


def test_folder_roundtrip():
    src = tempfile.mkdtemp(prefix="cs_src_")
    dst = tempfile.mkdtemp(prefix="cs_dst_")
    rng = random.Random(0)
    os.makedirs(os.path.join(src, "sub"))
    files = {
        "a.bin": bytes(rng.getrandbits(8) for _ in range(20000)),
        "sub/b.txt": b"the quick brown fox\n" * 1000,
        "empty.dat": b"",
    }
    for rel, data in files.items():
        with open(os.path.join(src, rel), "wb") as fh:
            fh.write(data)

    a, b = _pair()
    name = os.path.basename(src)
    sender = threading.Thread(target=send_path, args=(a, src))
    receiver = threading.Thread(target=recv_path, args=(b, dst))
    sender.start(); receiver.start()
    sender.join(60); receiver.join(60)
    a.shutdown(); b.shutdown()

    out = os.path.join(dst, name)
    for rel, data in files.items():
        p = os.path.join(out, rel)
        assert os.path.isfile(p), f"missing {rel}"
        with open(p, "rb") as fh:
            assert fh.read() == data, f"content mismatch {rel}"


def _tree(**files):
    src = tempfile.mkdtemp(prefix="cs_src_")
    for name, data in files.items():
        with open(os.path.join(src, name), "wb") as fh:
            fh.write(data)
    return src


def _transfer(src, dst, after_send=None, send_kw=None, **recv_kw):
    """Run both ends -> {"send"/"recv": result or exception}, seconds."""
    a, b = pair()
    res = {}

    def run(key, fn, *args, **kw):
        try:
            res[key] = fn(*args, **kw)
            if key == "send" and after_send:
                res["send_saw"] = after_send()
        except Exception as e:
            res[key] = e
    t0 = time.monotonic()
    ts = [threading.Thread(target=run, args=("send", send_path, a, src),
                           kwargs=send_kw, daemon=True),
          threading.Thread(target=run, args=("recv", recv_path, b, dst),
                           kwargs=recv_kw, daemon=True)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(20)
        assert not t.is_alive(), f"hung: {res}"
    took = time.monotonic() - t0
    a.shutdown(); b.shutdown()
    return res, took


def test_sender_waits_for_slow_extraction():
    """`send` returning means extracted, and neither side waits needlessly."""
    src = _tree(**{f"f{i}": b"hi" for i in range(100)})
    dst = tempfile.mkdtemp(prefix="cs_dst_")
    real = tarfile.TarFile.makefile
    extracting = 0.0  # measured: sleeps can take far longer than asked for

    def slow(*a, **k):
        nonlocal extracting
        t0 = time.monotonic()
        time.sleep(0.01)
        real(*a, **k)
        extracting += time.monotonic() - t0
    tarfile.TarFile.makefile = slow
    try:
        res, took = _transfer(src, dst, after_send=lambda: len(
            os.listdir(os.path.join(dst, os.path.basename(src)))))
    finally:
        tarfile.TarFile.makefile = real
    assert isinstance(res["send"], int) and res["send"] == res["recv"], res
    assert res["send_saw"] == 100, res
    assert took - extracting < 2.0, (took, extracting)


def test_receiver_failure_reaches_sender():
    src = _tree(a=b"x" * 100_000)
    real = tarfile.TarFile.makefile

    def full(*a, **k):
        raise OSError(28, "No space left on device")
    tarfile.TarFile.makefile = full
    try:
        res, _ = _transfer(src, tempfile.mkdtemp(prefix="cs_dst_"))
    finally:
        tarfile.TarFile.makefile = real
    assert isinstance(res["recv"], OSError), res
    assert isinstance(res["send"], ConnectionError), res
    assert "No space left" in str(res["send"])


def test_sender_failure_reaches_receiver():
    res, _ = _transfer("/no/such/path", tempfile.mkdtemp(prefix="cs_dst_"))
    assert isinstance(res["send"], FileNotFoundError), res
    assert isinstance(res["recv"], ConnectionError), res


def test_failure_is_not_held_up_by_a_stalled_peer():
    """Closing the archive after an error must not wait for room to send."""
    class Stalled:
        bytes_acked = 0
        reason = None

        def __init__(self, room):
            self.room = room         # blocks taken before it is full

        def send(self, data):
            self.room -= 1
            assert self.room >= -1, "tried to send more after the failure"
            if self.room < 0:        # Ctrl+C while waiting for room
                raise KeyboardInterrupt

        def abort(self, reason):
            self.reason = reason

    # Many sizes, as it matters which call writes the block: adding the file,
    # ending the archive or closing it.
    for size in range(10240, 20480, 512):
        path = os.path.join(_tree(a=bytes(size)), "a")
        for room in (0, 1):
            conn = Stalled(room)
            raises(KeyboardInterrupt, send_path, conn, path)
            assert conn.reason == "interrupted"

            def broken_progress(n, conn=conn):
                if not conn.room:
                    raise KeyboardInterrupt
            conn.room, conn.reason = room + 1, None
            raises(KeyboardInterrupt, send_path, conn, path, progress=broken_progress)
            assert conn.reason == "interrupted" and conn.room == 0

    # The error may also come from elsewhere, with part of a block still buffered.
    def broken(tar, *a, **k):
        tar.fileobj.write(b"part of an entry")
        raise OSError("disk read error")
    for method in ("addfile", "close"):
        conn, real = Stalled(1), getattr(tarfile.TarFile, method)
        setattr(tarfile.TarFile, method, broken)
        try:
            raises(OSError, send_path, conn, _tree(a=b"x"))
        finally:
            setattr(tarfile.TarFile, method, real)
        gc.collect()
        assert conn.reason == "disk read error" and conn.room == 1, (method, conn.room)


def test_symlink_to_send_is_followed():
    src = _tree(**{"v1.bin": b"payload"})
    os.mkdir(os.path.join(src, "dir"))
    with open(os.path.join(src, "dir", "f"), "wb") as fh:
        fh.write(b"inner")
    try:
        os.symlink("f", os.path.join(src, "dir", "inside"))
        os.symlink("v1.bin", os.path.join(src, "latest.bin"))
        os.symlink("dir", os.path.join(src, "folder"), target_is_directory=True)
        os.symlink("latest.bin", os.path.join(src, "chain"))
    except OSError:
        return  # Windows without the right to create them
    dst = tempfile.mkdtemp(prefix="cs_dst_")
    # A trailing separator, as added by a shell's completion, makes no difference.
    for name in ("latest.bin", "chain", "folder" + os.sep):
        res, _ = _transfer(os.path.join(src, name), dst)
        assert isinstance(res["send"], int) and isinstance(res["recv"], int), res
    for name, data in (("latest.bin", b"payload"), ("chain", b"payload"),
                       ("folder/f", b"inner")):
        path = os.path.join(dst, name)
        assert not os.path.islink(path), name
        with open(path, "rb") as fh:
            assert fh.read() == data, name
    assert not os.path.islink(os.path.join(dst, "folder"))
    assert os.readlink(os.path.join(dst, "folder", "inside")) == "f"


def test_failed_transfer_keeps_the_old_file():
    src = _tree(a=b"new a", b=os.urandom(500_000))
    dst = tempfile.mkdtemp(prefix="cs_dst_")
    out = os.path.join(dst, os.path.basename(src))
    os.mkdir(out)
    for name in "ab":
        with open(os.path.join(out, name), "wb") as fh:
            fh.write(b"old")
    a, b = pair()

    def feed():                        # all of a, half of b, and then an error
        packed = io.BytesIO()
        with tarfile.open(fileobj=packed, mode="w|") as tar:
            for name in "ab":
                tar.add(os.path.join(src, name), f"{os.path.basename(src)}/{name}")
        a.send(packed.getvalue()[:250_000])
        try:
            wait_for(lambda: a.bytes_acked == 250_000 and len(os.listdir(out)) == 3)
        finally:
            a.abort("disk read error")

    t = threading.Thread(target=feed, daemon=True)
    t.start()
    raises(ConnectionError, recv_path, b, dst)
    t.join(10)
    assert sorted(os.listdir(out)) == ["a", "b"]
    for name, data in (("a", b"new a"), ("b", b"old")):
        with open(os.path.join(out, name), "rb") as fh:
            assert fh.read() == data, name


def test_unusable_target_is_noticed_at_once():
    src = _tree(a=os.urandom(3_000_000))
    for what in ("directory", "read-only file"):
        dst = tempfile.mkdtemp(prefix="cs_dst_")
        target = os.path.join(dst, "a")
        if what == "directory":
            os.mkdir(target)
        else:
            with open(target, "wb") as fh:
                fh.write(b"precious")
            os.chmod(target, 0o444)
            if os.access(target, os.W_OK):
                continue  # root may write anything
        got = []
        res, _ = _transfer(os.path.join(src, "a"), dst, progress=got.append)
        assert isinstance(res["recv"], OSError), (what, res)
        assert isinstance(res["send"], ConnectionError), (what, res)
        assert got[-1] < 100_000, (what, got[-1])
        assert os.listdir(dst) == ["a"]
        if what != "directory":
            with open(target, "rb") as fh:
                assert fh.read() == b"precious"


def test_file_is_private_until_complete():
    if os.name == "nt":
        return
    src, dst, seen = _tree(a=b"secret"), tempfile.mkdtemp(prefix="cs_dst_"), []
    os.chmod(os.path.join(src, "a"), 0o640)
    real = os.replace

    def replace(part, target):
        seen.append(os.stat(part).st_mode & 0o777)
        real(part, target)
    os.replace = replace
    try:
        _transfer(os.path.join(src, "a"), dst)
    finally:
        os.replace = real
    assert seen == [0o600], seen
    assert os.stat(os.path.join(dst, "a")).st_mode & 0o777 == 0o640


def test_file_that_cannot_be_replaced_is_overwritten():
    src, dst = _tree(a=b"new"), tempfile.mkdtemp(prefix="cs_dst_")
    target = os.path.join(dst, "a")
    with open(target, "wb") as fh:
        fh.write(b"something old")
    real = os.replace

    def replace(part, target):
        raise PermissionError(13, "open in another program")
    os.replace = replace
    try:
        res, _ = _transfer(os.path.join(src, "a"), dst)
    finally:
        os.replace = real
    assert isinstance(res["send"], int) and isinstance(res["recv"], int), res
    assert os.listdir(dst) == ["a"]
    with open(target, "rb") as fh:
        assert fh.read() == b"new"


def test_named_pipe_is_written_to():
    if not hasattr(os, "mkfifo"):
        return
    src, dst = _tree(a=b"data"), tempfile.mkdtemp(prefix="cs_dst_")
    target = os.path.join(dst, "a")
    os.mkfifo(target)
    got, opened, real = [], [], os.open

    def reader():                   # like `cat`, done at the first end of file
        with open(target, "rb") as fh:
            got.append(fh.read())

    def spy(path, *args, **kw):
        opened.append(path)
        return real(path, *args, **kw)
    t = threading.Thread(target=reader, daemon=True)
    t.start()
    os.open = spy
    try:
        res, _ = _transfer(os.path.join(src, "a"), dst)
    finally:
        os.open = real
    assert isinstance(res["send"], int) and isinstance(res["recv"], int), res
    t.join(5)
    assert got == [b"data"]
    assert target not in opened     # opening it to try would end the reader


def test_existing_link_is_written_through():
    src, dst = _tree(a=b"new"), tempfile.mkdtemp(prefix="cs_dst_")
    link = os.path.join(dst, "a")
    try:
        os.symlink("real", link)
    except OSError:
        return  # Windows without the right to create them
    res, _ = _transfer(os.path.join(src, "a"), dst)
    assert isinstance(res["send"], int) and isinstance(res["recv"], int), res
    assert os.readlink(link) == "real"
    with open(os.path.join(dst, "real"), "rb") as fh:
        assert fh.read() == b"new"


def test_unsafe_entries():
    src = _tree(ok=b"fine")
    os.symlink("/etc/passwd", os.path.join(src, "link"))
    res, _ = _transfer(src, tempfile.mkdtemp(prefix="cs_dst_"))  # strict default
    assert isinstance(res["recv"], tarfile.FilterError), res
    assert isinstance(res["send"], ConnectionError), res

    dst, skipped, told = tempfile.mkdtemp(prefix="cs_dst_"), [], []
    res, _ = _transfer(src, dst, send_kw={"on_skip": told.append}, on_skip=skipped.append)
    assert isinstance(res["recv"], int) and isinstance(res["send"], int), res
    assert len(skipped) == 1 and "link" in skipped[0] and told == skipped
    assert os.listdir(os.path.join(dst, os.path.basename(src))) == ["ok"]

    res, _ = _transfer(src, tempfile.mkdtemp(prefix="cs_dst_"), on_skip=skipped.append)
    assert isinstance(res["recv"], int), res            # the sender's strict default
    assert isinstance(res["send"], RuntimeError) and "link" in str(res["send"]), res


def test_many_unsafe_entries():
    src = _tree()
    for i in range(1500):
        os.symlink("/etc/passwd", os.path.join(src, f"{chr(0x1F600) * 50}{i}"))
    skipped, told = [], []
    res, _ = _transfer(src, tempfile.mkdtemp(prefix="cs_dst_"),
                       send_kw={"on_skip": told.append}, on_skip=skipped.append)
    assert isinstance(res["send"], int) and len(skipped) == 1500, res
    # Few enough that this can't take long: the receiver doesn't wait for ever.
    shown = len(told) - 1
    assert 0 < shown < 100 and told == [*skipped[:shown], f"... and {1500 - shown} more"]


def test_receiver_that_has_everything_succeeds_whatever_the_sender_does():
    path = os.path.join(_tree(a=b"x"), "a")
    a, b = pair()
    res = []
    t = threading.Thread(target=lambda: res.append(recv_path(b, tempfile.mkdtemp())), daemon=True)
    real = transfer._write_result

    def stop_first(*args):
        a.abort("interrupted")
        real(*args)
    transfer._write_result = stop_first
    try:
        t.start()
        raises(ConnectionError, send_path, a, path)
        t.join(10)
    finally:
        transfer._write_result = real
    assert res and res[0] > 0


def test_what_the_receiver_may_answer():
    """If it doesn't say what it left out, that is no success."""
    src = _tree(a=b"x")
    path = os.path.join(src, "a")
    good = {b'{"skipped": []}': [], b'{"skipped": ["a\\nb"], "new": 1}': ["a?b"]}
    for answer in (*good, b"", b"{}", b"junk", b"[]", b'{"skipped": 3}', b'{"skipped": "abc"}',
                   b'{"skipped": [' + b'"",' * 100_000 + b'""]}', b'{"skipped": [3]}', b"\xff",
                   b"[" * 100_000, bytes(2_000_000)):
        a, b = pair()

        def receive(b=b, answer=answer):
            while b.recv():
                pass
            with contextlib.suppress(ConnectionError):  # it may not want all of it
                b.send(answer)
                b.close(5)
        t = threading.Thread(target=receive, daemon=True)
        t.start()
        told = []
        if answer in good:
            send_path(a, path, on_skip=told.append)
            assert told == good[answer]
        else:
            error = raises(RuntimeError, send_path, a, path, on_skip=told.append)
            assert "files may be missing" in str(error)
        t.join(10)
        assert not t.is_alive()
        a.shutdown(); b.shutdown()


def _receive(*chunks, **recv_kw):
    """What `recv_path` makes of a stream that isn't from `send_path` -> (its result or
    exception, the folder, what the sender got)."""
    a, b = pair()
    dst, res = tempfile.mkdtemp(prefix="cs_dst_"), []

    def receive():
        try:
            res.append(recv_path(b, dst, **recv_kw))
        except Exception as e:
            res.append(e)
    t = threading.Thread(target=receive, daemon=True)
    t.start()
    failed = None
    try:
        for data in chunks:
            a.send(data)
        a.send_eof()
        a.wait_sent(10)
    except ConnectionError as e:
        failed = e
    t.join(20)
    assert not t.is_alive(), "hung"
    a.abort(); b.abort()
    return res[0], dst, failed


def _member(name, data=b"x" * 512, format=tarfile.DEFAULT_FORMAT, **attrs):
    info = tarfile.TarInfo(name)
    info.size = len(data)
    for key, value in attrs.items():
        setattr(info, key, value)
    return info.tobuf(format) + data + bytes(-len(data) % 512)


END = bytes(1024)  # of an archive


def test_damaged_archive_is_no_success():
    """tarfile takes anything it doesn't know for the end, and what follows would be lost."""
    one, two = _member("one"), _member("two")
    for padding in (b"", bytes(10_240 - 2048), bytes(100_000)):
        got, dst, _ = _receive(one, END, padding)
        assert isinstance(got, int) and os.listdir(dst) == ["one"], got
    for rest in ([b"garbage!" * 64, two, END], [two[:100]], [], [END, two, END],
                 [END, bytes(5000), b"x"]):
        got, _, failed = _receive(one, *rest)
        assert isinstance(got, tarfile.ReadError), (got, [len(r) for r in rest])
        assert failed is None or "archive" in str(failed), failed
    # Nothing else shows that an empty file is missing, if it is the last
    lost = b"X" + _member("lost", b"")[1:]
    got, _, _ = _receive(one, lost, END)
    assert isinstance(got, tarfile.ReadError) and "damaged" in str(got), got


class _Script:
    """A connection that receives ``chunks``. With no other thread and no buffers, what is
    allocated is the work of `recv_path`."""

    def __init__(self, chunks):
        self.chunks = iter(chunks)
        self.data = b""
        self.taken = 0
        self.sent = b""
        self.told = None

    def recv_exact(self, n):
        out = []
        while n:
            if not self.data:
                self.data = memoryview(next(self.chunks, b""))
                if not self.data:
                    break
            out.append(self.data[:n])
            self.data = self.data[n:]
            n -= len(out[-1])
        self.taken += sum(map(len, out))
        return b"".join(out)

    def send(self, data):
        self.sent += data

    def close(self, timeout):
        pass

    def abort(self, reason=""):
        self.told = reason


def _pax(size=0, type=tarfile.XHDTYPE, /, **records):
    """A header with ``records``, and a comment of ``size`` bytes."""
    data = b""
    for key, value in {"comment": "x" * size, **records}.items():
        rest = f" {key.replace('__', '.')}={value}\n".encode()
        n = len(rest) + 1
        while n != len(rest) + len(str(n)):
            n = len(rest) + len(str(n))
        data += str(n).encode() + rest
    return _member("pax", data, type=type)


def _sparse_blocks(count):
    """The old GNU format: each block says that there is one more."""
    first = bytearray(_member("s", b"", type=tarfile.GNUTYPE_SPARSE))
    first[482] = 1
    first[148:156] = b" " * 8
    first[148:156] = b"%06o\0 " % sum(first)
    block = (b"%011o\0" % 1 * 42).ljust(512, b"\1")
    return itertools.chain([bytes(first)], itertools.repeat(block * 2048, count))


def test_memory_for_an_archive_is_limited():
    """However much there is of anything that tarfile would collect."""
    mib = [bytes(1 << 20)] * 48
    folder = _member("d", b"", type=tarfile.DIRTYPE)
    link = {"type": tarfile.SYMTYPE, "linkname": "/etc/passwd"}
    huge = [(_member("x", b"", type=kind, size=64 << 20), *mib) for kind in (
        tarfile.XHDTYPE, tarfile.GNUTYPE_LONGNAME, tarfile.GNUTYPE_LONGLINK,
        tarfile.SOLARIS_XHDTYPE)]
    never = "never sends"
    for what, chunks, error in [
            *[(f"huge header {i}", chunks, "too long") for i, chunks in enumerate(huge)],
            ("headers in a row", [_pax(100_000)] * 400, "too long"),
            ("a negative one before", [_member("x", b"", tarfile.GNU_FORMAT, size=-(1 << 40),
                                               type=tarfile.GNUTYPE_LONGNAME), *huge[0]],
             "too long"),
            ("global headers", (_pax(200_000, tarfile.XGLTYPE, **{f"k{i}": i}) + _member("f")
                                for i in range(200)), never),
            ("sparse", _sparse_blocks(48), never),
            ("sparse 1.0", [_pax(GNU__sparse__major=1, GNU__sparse__minor=0),
                            _member("s", b"", size=1 << 30), b"999999999\n".ljust(512, b"1"),
                            *[b"1\n" * (1 << 19)] * 48], never),
            ("sparse 0.1", [_pax(GNU__sparse__map="0,1", GNU__sparse__size=1), _member("s")],
             never),
            ("folders", [folder * 2000] * 400, "too many folders"),
            ("after the end", [_member("one"), END, *mib], "after the end"),
            ("files", [(_pax(200_000) + _member("f", b"")) * 5] * 50, None),
            ("a missing link", [_member("h", b"", type=tarfile.LNKTYPE, linkname="gone"),
                                *[_member("f") * 1000] * 20], "can't make the link 'h'"),
            ("left out", ((_pax(50_000) + _member("l" * 90, b"", **link))
                          for _ in range(1000)), None)]:
        conn = _Script(itertools.chain(chunks, [END]))
        skipped = transfer.SkipList(400)
        limit, transfer.MAX_FOLDERS = transfer.MAX_FOLDERS, 4 << 20
        tracemalloc.start()
        try:
            got = recv_path(conn, tempfile.mkdtemp(prefix="cs_dst_"), on_skip=skipped.add)
        except tarfile.ReadError as e:
            got = str(e)
            assert conn.told == got, (what, conn.told)
        finally:
            peak = tracemalloc.get_traced_memory()[1]
            tracemalloc.stop()
            transfer.MAX_FOLDERS = limit
        assert error in got if error else isinstance(got, int), (what, got)
        assert peak < 12 << 20, (what, peak)
        if what == "a missing link":
            assert conn.taken < 100_000, conn.taken     # found out at once
        if what == "left out":
            shown = len(skipped.lines()) - 1
            assert 0 < shown < 5 and skipped.lines()[-1] == f"... and {1000 - shown} more"
            assert len(conn.sent) < 5000


def test_entry_that_never_comes_is_not_waited_for():
    """If it is left out, tarfile passes over its claimed size, without noticing the end."""
    conn = _Script([_member("one"), _member("../out", b"", size=1 << 60), END])
    res = []

    def receive():
        try:
            res.append(recv_path(conn, tempfile.mkdtemp(prefix="cs_dst_"), on_skip=str))
        except tarfile.ReadError as e:
            res.append(str(e))
    threading.Thread(target=receive, daemon=True).start()
    wait_for(lambda: res)
    assert res == ["damaged archive: unexpected end of data"], res


def test_an_archive_that_python_cannot_extract_is_an_error_like_others():
    """One that the command line shows as a message, not a traceback."""
    one, two = _member("one"), _member("two")
    for what, bad in [
            ("missing link", _member("h", b"", type=tarfile.LNKTYPE, linkname="gone")),
            ("time", _member("t", mtime=1 << 70)),
            ("null", _pax(path="a\0b") + _member("a")),
            ("sparse", _pax(GNU__sparse__map="x") + _member("s")),
            ("nested", _pax() * 2000 + _member("n"))]:
        got, _, failed = _receive(one, bad, two, END)
        # On Windows, the null is an OSError already.
        assert isinstance(got, (tarfile.ReadError, OSError)), (what, got)
        assert failed is None or str(got) in str(failed), (what, failed)


def test_nothing_is_lost_after_a_link_that_cannot_be_made():
    """tarfile would look for a file to copy instead, and so skip all the rest."""
    if sys.platform == "win32":
        return  # there tarfile catches other errors, and only this can be simulated
    real = os.symlink

    def symlink(*_, **__):
        raise NotImplementedError
    os.symlink = symlink
    try:
        for target in ("one", "gone"):
            got, _, failed = _receive(
                _member("one"), _member("l", b"", type=tarfile.SYMTYPE, linkname=target),
                _member("two"), END)
            assert isinstance(got, tarfile.ReadError) and "the link 'l'" in str(got), got
            assert failed is None or "the link 'l'" in str(failed), failed
    finally:
        os.symlink = real


def test_many_files_and_folders_arrive():
    """More than any part of an archive is remembered."""
    src, dst = _tree(), tempfile.mkdtemp(prefix="cs_dst_")
    for i in range(300):
        os.makedirs(os.path.join(src, f"d{i}", "below"))
        with open(os.path.join(src, f"d{i}", "below", "file"), "wb") as fh:
            fh.write(b"%d" % i)
    if sys.platform != "win32":
        os.link(os.path.join(src, "d7", "below", "file"), os.path.join(src, "d8", "same"))
    for i in range(300):
        os.utime(os.path.join(src, f"d{i}"), (1000 + i, 1000 + i))
    res, _ = _transfer(src, dst)
    assert isinstance(res["send"], int) and isinstance(res["recv"], int), res
    out = os.path.join(dst, os.path.basename(src))
    assert len(os.listdir(out)) == 300
    for i in range(300):
        with open(os.path.join(out, f"d{i}", "below", "file"), "rb") as fh:
            assert fh.read() == b"%d" % i
        assert os.stat(os.path.join(out, f"d{i}")).st_mtime == 1000 + i
    if sys.platform != "win32":
        assert os.path.samefile(os.path.join(out, "d7", "below", "file"),
                                os.path.join(out, "d8", "same"))


def test_long_names_and_links_still_arrive():
    name = "\N{SNOWMAN}" * 80
    src = _tree(**{name: b"x"})
    os.symlink(name, os.path.join(src, "link"))
    dst = tempfile.mkdtemp(prefix="cs_dst_")
    res, _ = _transfer(src, dst)
    assert isinstance(res["send"], int) and isinstance(res["recv"], int), res
    with open(os.path.join(dst, os.path.basename(src), "link"), "rb") as fh:
        assert fh.read() == b"x"


def test_socket_is_reported():
    if not hasattr(socket, "AF_UNIX") or sys.platform == "win32":
        return
    src = _tree(ok=b"fine")
    with socket.socket(socket.AF_UNIX) as s:
        here = os.getcwd()
        os.chdir(src)  # its path may be too long for a socket
        try:
            s.bind("sock")
        finally:
            os.chdir(here)
        name = os.path.basename(src)
        for path, left in ((src, f"{name}/sock"), (os.path.join(src, "sock"), "sock")):
            dst, skipped, told = tempfile.mkdtemp(prefix="cs_dst_"), [], []
            res, _ = _transfer(path, dst, send_kw={"on_skip": told.append},
                               on_skip=skipped.append)
            assert isinstance(res["send"], int) and isinstance(res["recv"], int), res
            assert told == skipped == [f"{left!r} is a special file"], (told, skipped)
            assert os.listdir(dst) == ([name] if path == src else [])
        res, _ = _transfer(src, tempfile.mkdtemp(prefix="cs_dst_"))  # strict default
        assert isinstance(res["recv"], tarfile.FilterError), res
        assert isinstance(res["send"], ConnectionError), res


def test_destination_is_checked_without_making_it():
    root = _tree(file=b"x")
    transfer.check_destination(root)
    transfer.check_destination(os.path.join(root, "new", "folder"))
    assert os.listdir(root) == ["file"]
    for bad in ("file", os.path.join("file", "below")):
        raises(NotADirectoryError, transfer.check_destination, os.path.join(root, bad))
    if sys.platform != "win32" and os.geteuid():
        os.chmod(root, 0o500)
        try:
            raises(PermissionError, transfer.check_destination, os.path.join(root, "new"))
            transfer.check_destination(root)  # what is in it may still be writable
        finally:
            os.chmod(root, 0o700)


def test_destination_is_checked_as_the_system_sees_it():
    raises(FileNotFoundError, transfer.check_destination, "")
    if sys.platform == "win32":
        return  # removes ".." without following links
    root = _tree()
    os.makedirs(os.path.join(root, "real", "sub"))
    os.mkdir(os.path.join(root, "locked"))
    os.symlink(os.path.join(root, "real", "sub"), os.path.join(root, "locked", "link"))
    os.symlink("gone", os.path.join(root, "dangling"))
    here = os.getcwd()
    os.chdir(os.path.join(root, "locked"))
    os.chmod(".", 0o500)
    try:
        for good in ("link/../out", "link/new/out/", "link/", ".", root + "/a//b/../c"):
            transfer.check_destination(good)
            os.makedirs(good, exist_ok=True)  # it was right
        assert os.path.isdir(os.path.join(root, "real", "out"))
        for bad in ("../dangling", "../dangling/", "../dangling/out"):
            raises(NotADirectoryError, transfer.check_destination, bad)
        if os.geteuid():
            raises(PermissionError, transfer.check_destination, "out")
            raises(PermissionError, transfer.check_destination, "link/../../locked/out")
    finally:
        os.chmod(".", 0o700)
        os.chdir(here)


def test_known_holes_of_old_versions_are_noticed():
    real = getattr(tarfile, "LinkFallbackError", None)
    try:
        tarfile.LinkFallbackError = Exception
        assert not transfer.extraction_has_known_holes()
        del tarfile.LinkFallbackError
        assert transfer.extraction_has_known_holes()
    finally:
        if real:
            tarfile.LinkFallbackError = real


def test_no_unsafe_fallback_on_old_python():
    real = tarfile.data_filter
    del tarfile.data_filter
    try:
        a, b = pair()
        raises(RuntimeError, recv_path, b, tempfile.mkdtemp(prefix="cs_dst_"))
        a.abort()
    finally:
        tarfile.data_filter = real


def test_progress():
    for size, shown in ((0, "0 B"), (1023, "1023 B"), (1536, "1.5 KiB"), (5 << 20, "5.0 MiB"),
                        (3 << 30, "3.0 GiB"), (1 << 41, "2.0 TiB")):
        assert transfer.human(size) == shown

    now, said = 100.0, []

    def info(text, *args, extra=None):
        said.append((text % args, bool(extra and extra["progress"])))
    with (mock.patch.object(transfer, "time", mock.Mock(monotonic=lambda: now)),
          mock.patch.object(transfer.log, "info", info)):
        meter = transfer.RateMeter("sent")
        for at, size in ((102.0, 4096), (102.1, 5000), (104.0, 1 << 20)):
            now = at
            meter(size)
        now = 110.0
        meter.done(5 << 20)
    assert said == [("sent: 4.0 KiB  (2.0 KiB/s)", True),     # the second came too soon
                    ("sent: 1.0 MiB  (256.0 KiB/s)", True),
                    ("sent: 5.0 MiB in 10.0s (512.0 KiB/s)", False)]


def test_progress_counts_what_has_arrived():
    src, dst = _tree(a=os.urandom(1_000_000)), tempfile.mkdtemp(prefix="cs_dst_")
    seen = []
    res, _ = _transfer(os.path.join(src, "a"), dst, progress=seen.append)
    assert res["send"] == res["recv"] >= 1_000_000, res
    assert seen == sorted(seen) and seen[0] < 1_000_000 <= seen[-1] <= res["recv"], seen


if __name__ == "__main__":
    main(globals())
