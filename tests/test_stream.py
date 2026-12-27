import contextlib
import io
import logging
import os
import random
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from clipstream.stream import Connection
from clipstream.transport import InMemoryTransport, SharedSlot


def _run_pair(password=None, noise=False, size_a=40_000, size_b=25_000,
              mtu=1024, seed=1):
    rng = random.Random(seed)
    data_a = bytes(rng.getrandbits(8) for _ in range(size_a))
    data_b = bytes(rng.getrandbits(8) for _ in range(size_b))

    slot = SharedSlot()
    a = Connection(InMemoryTransport(slot), active=True, password=password,
                   mtu=mtu, poll=0.0005, rtx_base=0.02, rtx_cap=0.5)
    b = Connection(InMemoryTransport(slot), active=False, password=password,
                   mtu=mtu, poll=0.0005, rtx_base=0.02, rtx_cap=0.5)

    got_a = bytearray()
    got_b = bytearray()
    stop_noise = threading.Event()

    def noise_fn():
        while not stop_noise.is_set():
            time.sleep(rng.uniform(0.01, 0.04))
            if rng.random() < 0.5:
                slot.write("garbage-" + str(rng.random()))

    def sender(conn, data):
        conn.send(data)
        conn.close(timeout=60)

    def receiver(conn, sink):
        while True:
            chunk = conn.recv(timeout=60)
            if not chunk:
                break
            sink += chunk

    a.start(); b.start()
    a.connect(timeout=30); b.connect(timeout=30)

    threads = [
        threading.Thread(target=sender, args=(a, data_a)),
        threading.Thread(target=sender, args=(b, data_b)),
        threading.Thread(target=receiver, args=(a, got_a)),  # a receives b's data
        threading.Thread(target=receiver, args=(b, got_b)),  # b receives a's data
    ]
    nt = threading.Thread(target=noise_fn) if noise else None
    if nt:
        nt.start()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=90)
    stop_noise.set()
    if nt:
        nt.join(timeout=5)
    a.shutdown()
    b.shutdown()

    assert bytes(got_b) == data_a, f"a->b mismatch: {len(got_b)}/{len(data_a)}"
    assert bytes(got_a) == data_b, f"b->a mismatch: {len(got_a)}/{len(data_b)}"


def test_clean_fullduplex():
    _run_pair(noise=False)


def test_with_noise():
    _run_pair(noise=True, size_a=12_000, size_b=9_000, mtu=512, seed=7)


def test_encrypted():
    _run_pair(password=b"hunter2", noise=True, size_a=10_000, size_b=8_000,
              mtu=700, seed=3)


def test_frames_are_logged_and_nothing_is_printed():
    log, seen, out = logging.getLogger("clipstream"), [], io.StringIO()
    handler = logging.Handler(logging.DEBUG)
    handler.emit = lambda record: seen.append(record.getMessage())
    log.addHandler(handler)
    before = log.level
    log.setLevel(logging.DEBUG)
    try:
        with contextlib.redirect_stderr(out), contextlib.redirect_stdout(out):
            _run_pair(size_a=1000, size_b=1000)
    finally:
        log.removeHandler(handler)
        log.setLevel(before)
    assert {" ".join(s.split()[:2]) for s in seen} >= {
        "active READ", "active WROTE", "passive READ", "passive WROTE"}, seen
    assert out.getvalue() == ""


if __name__ == "__main__":
    from _util import main
    main(globals())
