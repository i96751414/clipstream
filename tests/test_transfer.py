import os
import random
import sys
import tarfile
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from _util import main, pair, raises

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


def _transfer(src, dst, after_send=None, **recv_kw):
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
    ts = [threading.Thread(target=run, args=("send", send_path, a, src), daemon=True),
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


def test_unsafe_entries():
    src = _tree(ok=b"fine")
    os.symlink("/etc/passwd", os.path.join(src, "link"))
    res, _ = _transfer(src, tempfile.mkdtemp(prefix="cs_dst_"))  # strict default
    assert isinstance(res["recv"], tarfile.FilterError), res
    assert isinstance(res["send"], ConnectionError), res

    dst, skipped = tempfile.mkdtemp(prefix="cs_dst_"), []
    res, _ = _transfer(src, dst, on_skip=skipped.append)
    assert isinstance(res["recv"], int) and isinstance(res["send"], int), res
    assert len(skipped) == 1 and "link" in skipped[0]
    assert os.listdir(os.path.join(dst, os.path.basename(src))) == ["ok"]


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
