import contextlib
import gc
import io
import os
import random
import sys
import tarfile
import tempfile
import threading
import time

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
    """None at all comes from an older version. Anything we don't know is no success."""
    src = _tree(a=b"x")
    path = os.path.join(src, "a")
    good = {b"": [], b"{}": [], b'{"skipped": ["a\\nb"], "new": 1}': ["a?b"]}
    for answer in (*good, b"junk", b"[]", b'{"skipped": 3}', b'{"skipped": "abc"}',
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
            raises(RuntimeError, send_path, a, path, on_skip=told.append)
        t.join(10)
        assert not t.is_alive()
        a.shutdown(); b.shutdown()


def test_no_unsafe_fallback_on_old_python():
    real = tarfile.data_filter
    del tarfile.data_filter
    try:
        a, b = pair()
        raises(RuntimeError, recv_path, b, tempfile.mkdtemp(prefix="cs_dst_"))
        a.abort()
    finally:
        tarfile.data_filter = real


if __name__ == "__main__":
    main(globals())
