"""Shared helpers: clipboard models with latency/faults, and a tiny runner."""
import concurrent.futures
import faulthandler
import os
import random
import shutil
import sys
import tempfile
import threading
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from clipstream import stream
from clipstream.stream import Connection
from clipstream.transport import SharedSlot, Transport

stream.RST_LINGER = 0.2
FAST = dict(poll=0.001, rtx_base=0.03, rtx_cap=0.3, linger=0.2)
# For tests that lose frames. If the last ACK is lost, the peer repeats its FIN within the
# default linger. With less, we may be gone by then, and it waits until ``idle_timeout``.
LOSSY = dict(linger=1.0)
TOO_LONG = 120  # seconds, for all tests of a file


class Slot(Transport):
    """One shared clipboard. ``op`` = seconds per read/write; ``tokens=False``
    models platforms without a cheap change counter."""

    def __init__(self, slot, op=0.0, tokens=True):
        self.slot, self.op, self.tokens = slot, op, tokens
        self.writes = 0

    def read(self, n=None):
        time.sleep(self.op)
        held = self.slot.read()
        return held and held[:n]

    def write(self, text):
        time.sleep(self.op)
        self.writes += 1
        self.slot.write(text)

    def token(self):
        return self.slot.token() if self.tokens else None


class Synced(Slot):
    """Own clipboard, mirrored to the peer's after ``delay`` s (RDP/VM style).
    Like many sync tools it skips content equal to what it last sent."""

    def __init__(self, mine, peer, delay):
        super().__init__(mine)
        self.peer, self.delay, self.last = peer, delay, None

    def write(self, text):
        super().write(text)
        if text != self.last:
            self.last = text
            t = threading.Timer(self.delay, self.peer.write, (text,))
            t.daemon = True
            t.start()


def synced_pair(delay):
    a, b = SharedSlot(), SharedSlot()
    return Synced(a, b, delay), Synced(b, a, delay)


def connect(ta, tb, **kw):
    """Connected (active, passive) pair over the two transports."""
    opts = {**FAST, **kw}
    a = Connection(ta, active=True, **opts)
    b = Connection(tb, active=False, **opts)
    b.start()
    a.connect(timeout=10)
    b.connect(timeout=10)
    return a, b


def pair(**kw):
    slot = SharedSlot()
    return connect(Slot(slot), Slot(slot), **kw)


def one_way(ta, tb, data, limit=30, **kw):
    """Send ``data`` a->b with b sending nothing, as in a file transfer; check
    it arrives intact and both sides close cleanly. Returns (a, b, seconds)."""
    a, b = connect(ta, tb, **kw)
    got, errors = bytearray(), []

    def guard(fn):
        def run():
            try:
                fn()
            except Exception as e:
                errors.append(e)
        t = threading.Thread(target=run, daemon=True)
        t.start()
        return t

    def tx():
        a.send(data)
        a.close()
        assert a.recv() == b""
        a.shutdown()

    def rx():
        while True:
            chunk = b.recv()
            if not chunk:
                break
            got.extend(chunk)
        b.close()
        b.shutdown()

    t0 = time.monotonic()
    threads = [guard(tx), guard(rx)]
    for t in threads:
        t.join(max(0.0, limit - (time.monotonic() - t0)))
    stuck = any(t.is_alive() for t in threads)
    took = time.monotonic() - t0
    assert not stuck, f"stalled: {len(got)}/{len(data)} bytes after {limit}s"
    assert not errors, errors
    assert bytes(got) == data, f"corrupt: {len(got)}/{len(data)} bytes"
    return a, b, took


def raises(exc, fn, *args, **kw):
    try:
        fn(*args, **kw)
    except exc as e:
        return e
    raise AssertionError(f"{exc.__name__} not raised")


def wait_for(pred, timeout=5.0):
    end = time.monotonic() + timeout
    while not pred():
        assert time.monotonic() < end, "condition not reached"
        time.sleep(0.005)


def copy(text, *clipboards):
    """Copy ``text`` as a user would, to the clipboards of an idle connection. If that is
    just checking whether the peer is there, it may still replace it: then again."""
    for _ in range(20):
        for c in clipboards:
            c.write(text)
        time.sleep(0.3)
        if all(c.read() == text for c in clipboards):
            return
    raise AssertionError("what was copied never stays")


def rand_bytes(n, seed=0):
    return random.Random(seed).randbytes(n)


def main(namespace, workers=1):
    """Run every test_* function in ``namespace``; exit 1 if any fails. Use
    ``workers`` > 1 only for tests that wait a lot and patch no globals."""
    def run(item):
        name, fn = item
        t0 = time.monotonic()
        try:
            fn()
            print(f"ok    {name} ({time.monotonic() - t0:.1f}s)\n", end="", flush=True)
            return True
        except Exception:
            print(f"FAIL  {name}\n{traceback.format_exc()}", flush=True)
            return False

    assert workers == 1 or "mock" not in namespace, \
        "what one test patches would reach those that run at the same time"
    faulthandler.dump_traceback_later(TOO_LONG, exit=True)  # a test hangs: show where
    tests = [(n, f) for n, f in namespace.items()
             if n.startswith("test_") and callable(f)]
    # All temp dirs the tests make go below this one, removed at the end.
    tempfile.tempdir = tempfile.mkdtemp(prefix="clipstream_test_")
    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        ok = all(list(pool.map(run, tests)))
    shutil.rmtree(tempfile.tempdir, ignore_errors=True)
    sys.stdout.flush()
    os._exit(0 if ok else 1)  # don't wait for engine threads of failed tests
