"""Benchmark clipstream on a modelled clipboard; the real one is never touched.

    python3 benchmarks/run.py                       # measure the working tree
    python3 benchmarks/run.py --against origin/main # ... and compare with a commit

With --against, both versions run in turns and the exit status is 1 if the
working tree is slower than the thresholds below allow.

The clipboard model is one shared slot where each read or write takes a fixed
time, and some more for each byte. Only the public API is used, so the
script can also measure older or refactored versions.
"""
import argparse
import contextlib
import glob
import json
import os
import random
import re
import statistics
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MIB = 1024 * 1024

# name -> (payload, does the platform have a cheap change counter?)
TRANSFERS = {
    "random/token": ("random", True),    # Windows, macOS
    "random/poll": ("random", False),    # Linux
    "source/token": ("source", True),
    "source/poll": ("source", False),
    "small-files/poll": ("files", False),
    "mixed/token": ("mixed", True),      # source code and random data in turns
    "limited/token": ("random", True),   # texts of over 100,000 characters get lost
}
LIMIT = 100_000                          # as with Windows Cloud Clipboard
# With --long: enough to try larger frames, which takes some 25 s each time
LONG = {
    "long-random/token": ("random", True),
    "long-source/token": ("source", True),
}

# Small requests, as with an interactive program over `pipe`.
# name -> (change counter?, seconds from the first to the second part of the answer)
REQUESTS = {
    "requests/token": (True, 0),
    "requests/poll": (False, 0),
    "shell/token": (True, 0.02),     # an echo, and then the output
    "shell/poll": (False, 0.02),
}
# ... on the only busy stream of a `Mux`. Left out for versions that have none.
MUX_REQUESTS = {
    "mux-requests/token": True,
    "mux-requests/poll": False,
}
# ... each on a new stream, as for a web page over `forward`, to a server that needs 20 ms.
NEW_STREAMS = {
    "mux-new/token": True,
    "mux-new/poll": False,
}

# Small requests on one stream of a `Mux`, while another sends in bulk: the time each request
# takes, and the speed of the other. Left out for versions that have no `Mux`.
# name -> (payload, change counter?, frame size in KiB instead of --mtu, how many send in bulk)
STREAMS = {
    "mux-random/poll": ("random", False, None, 1),
    "mux-source/poll": ("source", False, None, 1),
    "mux-random-1M/poll": ("random", False, 1024, 1),
    "mux-source-1M/poll": ("source", False, 1024, 1),
    "mux-many/token": ("random", True, None, 30),
    "mux-both/token": ("random", True, None, 1),  # as much in the other direction, too
}
# The same, but through a file, and for a request in the other direction than the bulk.
FILE_STREAMS = {"mux-file": ("random", False, None, 1)}

# Without a clipboard: a real file, and real commands that each take --op ms longer than the
# processes they need. Left out for versions that have no `via`.
VIA = ["via-file", "via-file-4M", "via-commands"]  # -4M: 128 MiB in frames of 4 MiB. There, the
                                                   # time that the processor needs counts most

# metric -> (unit, is higher better?, tolerated relative change)
METRICS = {
    "speed": ("MiB/s", True, 0.05),
    "writes": ("writes", False, 0.10),
    "reads": ("reads", False, 0.10),
    "time": ("ms", False, 0.15),
}


# -- what is measured (runs in a child process) ------------------------------
class SlowSlot:
    """One peer's view of the shared clipboard."""
    jitter = 0.0  # see --jitter
    per_byte = 0.0  # seconds, see --per-mib
    limit = None

    def __init__(self, shared, tokens, op):
        self.shared, self.tokens, self.op = shared, tokens, op
        self.reads = self.writes = 0

    def read(self, n=None):
        # The text is fetched somewhere in between. Taking it at the end would let a
        # peer that is always reading see each frame early, faster than is possible.
        self.spend(self.op / 2)
        text = self.shared["text"]
        self.spend(self.op / 2 + self.per_byte * len(text or b""))
        self.reads += 1
        return text and text[:n]

    def spend(self, seconds):
        time.sleep(seconds * random.uniform(1 - self.jitter, 1 + self.jitter))

    def write(self, text):
        self.spend(self.op + self.per_byte * len(text))
        self.writes += 1
        if self.limit and len(text) > self.limit:
            return
        with self.shared["lock"]:
            self.shared["text"] = text
            self.shared["n"] += 1

    def token(self):
        return self.shared["n"] if self.tokens else None


def on_clipboard(view):
    """``view`` as what this version uses for a clipboard."""
    from clipstream import clipboard

    if hasattr(clipboard, "ClipboardTransport"):  # before back ends were transports
        return clipboard.ClipboardTransport(view)
    view.holds = clipboard.Backend.holds
    return view


def make_payload(kind, where, scale):
    path = os.path.join(where, kind)
    if kind == "files":
        os.mkdir(path)
        rng = random.Random(1)
        for i in range(500):
            with open(os.path.join(path, f"{i}.bin"), "wb") as fh:
                fh.write(rng.randbytes(1024))
        return path
    if kind == "random":
        data = random.Random(1).randbytes(2 * MIB * scale)
    elif kind == "mixed":
        with open(make_payload("source", where, scale), "rb") as fh:
            source, rng, n = fh.read(), random.Random(1), 200 * 1024
        data = b"".join(source[i:i + n] + rng.randbytes(n) for i in range(0, len(source), n))
    else:
        parts = []
        for name in sorted(glob.glob(os.path.join(os.path.dirname(os.__file__), "*.py"))):
            with open(name, "rb") as fh:
                parts.append(fh.read())
        data, size = b"".join(parts), 4 * MIB * scale
        data = (data * (size // len(data) + 1))[:size]
    with open(path, "wb") as fh:
        fh.write(data)
    return path


def frame_size(mtu):
    """The option for the size of a frame, if it isn't to be the default"""
    return {"mtu": mtu * 1024} if mtu else {}


def make_pair(tokens, op, mtu, **options):
    """-> their views of the clipboard, and two ends yet to be connected"""
    from clipstream import Connection, clipboard

    shared = {"text": None, "n": 0, "lock": threading.Lock()}
    ends = SlowSlot(shared, tokens, op), SlowSlot(shared, tokens, op)
    # Same settings as the command line tool. (Older versions always polled every 30 ms.)
    platform = clipboard.WindowsBackend if tokens else clipboard.Backend
    a, b = (Connection(on_clipboard(t), active=t is ends[0],
                       poll=getattr(platform, "poll", 0.03), **frame_size(mtu), **options)
            for t in ends)
    return ends, a, b


def make_via_pair(where, mtu):
    """-> two ends yet to be connected, through what `ViaTransport` is given"""
    from clipstream import Connection
    from clipstream.via import ViaTransport

    ends = [ViaTransport(*where) for _ in range(2)]
    return [Connection(t, active=t is ends[0], poll=t.poll, **frame_size(mtu)) for t in ends]


def measure_requests(name, op, mtu, count=10):
    tokens, pause = REQUESTS[name]
    ends, a, b = make_pair(tokens, op, mtu)
    b.start()
    a.connect()
    b.connect()

    def answer():
        for _ in range(count + 1):
            data = b.recv_exact(10)
            b.send(data[:5])
            time.sleep(pause)
            b.send(data[5:])

    threading.Thread(target=answer, daemon=True).start()
    took = []
    for i in range(count + 1):
        if i == 1:  # the first also completes the handshake
            before = sum(t.writes for t in ends)
        t0 = time.perf_counter()
        a.send(b"0123456789")
        a.recv_exact(10)
        took.append(time.perf_counter() - t0)
    writes = sum(t.writes for t in ends) - before
    a.abort()
    b.abort()
    return {"time": statistics.median(took[1:]) * 1000, "writes": writes}


def measure_mux_requests(name, op, mtu, count=20):
    try:
        from clipstream.mux import Mux
    except ImportError:
        return {}
    ends, a, b = make_pair(MUX_REQUESTS[name], op, mtu)
    b.start()
    a.connect()
    b.connect()
    near, far = Mux(a), Mux(b)
    stream, other = near.open(b"requests"), far.accept()

    def answer():
        while True:
            other.send(other.recv())

    threading.Thread(target=answer, daemon=True).start()
    took = []
    for i in range(count + 3):
        if i == 3:  # the first ones come with the handshake, and teach it what to expect
            before = sum(t.writes for t in ends)
        t0 = time.perf_counter()
        stream.send(b"0123456789")
        stream.recv()
        took.append(time.perf_counter() - t0)
    writes = sum(t.writes for t in ends) - before
    return {"time": statistics.median(took[3:]) * 1000, "writes": writes}


def measure_new_streams(name, op, mtu, count=20):
    try:
        from clipstream.mux import Mux
    except ImportError:
        return {}
    _, a, b = make_pair(NEW_STREAMS[name], op, mtu)
    b.start()
    a.connect()
    b.connect()
    near, far = Mux(a), Mux(b)

    def serve():
        while True:
            stream = far.accept()
            stream.confirm()
            request = stream.recv()
            time.sleep(0.02)
            stream.send(request)
            stream.send_eof()

    threading.Thread(target=serve, daemon=True).start()
    took = []
    for _ in range(count + 3):
        time.sleep(random.uniform(0, 4 * op))
        t0 = time.perf_counter()
        stream = near.open(b"new")
        stream.send(b"0123456789")
        stream.send_eof()
        while stream.recv():
            pass
        took.append(time.perf_counter() - t0)
    return {"time": statistics.median(took[3:]) * 1000}


def measure_streams(name, op, mtu, seconds=8):
    try:
        from clipstream.mux import Mux
        from clipstream.stream import ConnectionError
        if name in FILE_STREAMS:
            import clipstream.via  # noqa: F401
    except ImportError:
        return {}
    kind, tokens, own_mtu, count = (STREAMS | FILE_STREAMS)[name]
    tmp = tempfile.TemporaryDirectory(prefix="clipstream_bench_")
    with open(make_payload(kind, tmp.name, 2), "rb") as fh:
        data = fh.read()
    if name in FILE_STREAMS:
        slot = os.path.join(tmp.name, "slot")
        with open(slot, "w"):
            pass
        op, (a, b) = 0.01, make_via_pair([f"file:{slot}"], own_mtu or mtu)
    else:
        _, a, b = make_pair(tokens, op, own_mtu or mtu)
    b.start()
    a.connect()
    b.connect()
    near, far = Mux(a), Mux(b)
    src, dst = (far, near) if name in FILE_STREAMS else (near, far)
    sources = [src.open(b"bulk") for _ in range(count)]
    sinks = [dst.accept() for _ in range(count)]
    if name == "mux-both/token":
        sources.append(dst.open(b"bulk"))
        sinks.append(src.accept())
    small, other = near.open(b"small"), far.accept()
    received = 0

    def send(stream):  # in pieces, like `forward`, and each something else
        off = sources.index(stream) * len(data) // count % len(data)
        while True:
            stream.send(data[off:off + 64 * 1024])
            off = (off + 64 * 1024) % len(data)

    def receive(stream):
        nonlocal received
        while True:
            n = len(stream.recv())
            with lock:
                received += n

    def answer(stream):
        while True:
            stream.send(stream.recv())

    def run(fn, stream):
        with contextlib.suppress(ConnectionError):  # once it is over
            fn(stream)

    lock = threading.Lock()
    for what in ((answer, other), *((send, s) for s in sources), *((receive, s) for s in sinks)):
        threading.Thread(target=run, args=what, daemon=True).start()
    time.sleep(2)  # until it is up to speed
    before, t0, took = received, time.perf_counter(), []
    while time.perf_counter() - t0 < seconds:
        # Not always when a frame has just arrived, as if they knew.
        time.sleep(random.uniform(0, 6 * op))
        t = time.perf_counter()
        small.send(b"0123456789")
        small.recv()
        took.append(time.perf_counter() - t)
    result = {"speed": (received - before) / MIB / (time.perf_counter() - t0),
              "time": statistics.median(took) * 1000}
    a.abort()
    b.abort()
    tmp.cleanup()
    return result


def measure_transfer(name, op, mtu, scale):
    from clipstream.stream import ConnectionError
    from clipstream.transfer import recv_path, send_path

    kind, tokens = (TRANSFERS | LONG)[name]
    options = {}
    if name in LONG:
        scale = {"random": 12, "source": 24}[kind]
    if name == "limited/token":
        SlowSlot.limit, options = LIMIT, {"idle_timeout": 12}
    ends, a, b = make_pair(tokens, op, mtu, **options)

    def receive(*args):
        with contextlib.suppress(ConnectionError):  # the sender reports it
            recv_path(*args)

    with tempfile.TemporaryDirectory(prefix="clipstream_bench_") as tmp:
        path = make_payload(kind, tmp, scale)
        b.start()
        a.connect()
        b.connect()
        before = [(t.reads, t.writes) for t in ends]
        receiver = threading.Thread(target=receive, args=(b, os.path.join(tmp, "out")), daemon=True)
        t0 = time.perf_counter()
        receiver.start()
        try:
            size = send_path(a, path)
        except ConnectionError:  # versions that don't find out what the link takes
            return {"speed": 0.0}
        took = time.perf_counter() - t0
        reads = sum(t.reads - r for t, (r, _) in zip(ends, before, strict=True))
        writes = sum(t.writes - w for t, (_, w) in zip(ends, before, strict=True))
        receiver.join(10)
        a.shutdown()
        b.shutdown()
    return {"speed": size / MIB / took, "reads": reads, "writes": writes}


def measure_via(name, op, mtu, scale):
    try:
        import clipstream.via  # noqa: F401
    except ImportError:
        return {}
    from clipstream.transfer import recv_path, send_path

    if name == "via-file-4M":
        mtu, scale = 4096, 64 * scale
    with tempfile.TemporaryDirectory(prefix="clipstream_bench_") as tmp:
        slot = os.path.join(tmp, "slot")
        with open(slot, "w"):
            pass
        where = [f"file:{slot}"] if name.startswith("via-file") else [
            f"cmd:sh -c 'sleep {op}; cat {slot}'",
            f"cmd:sh -c 'sleep {op}; cat > {slot}.$$ && mv {slot}.$$ {slot}'"]
        a, b = make_via_pair(where, mtu)
        path = make_payload("random", tmp, scale)
        b.start()
        a.connect()
        b.connect()
        receiver = threading.Thread(
            target=recv_path, args=(b, os.path.join(tmp, "out")), daemon=True)
        t0 = time.perf_counter()
        receiver.start()
        size = send_path(a, path)
        took = time.perf_counter() - t0
        receiver.join(10)
        a.shutdown()
        b.shutdown()
    return {"speed": size / MIB / took}


def measure_frames(mtu):
    """Best time to encode/decode one full frame, to and from the text on a clipboard."""
    from clipstream.frame import F_DATA, Frame, ROLE_ACTIVE, ROLE_PASSIVE
    from clipstream.link import FrameLink
    from clipstream.secure import Cipher

    def best(fn):
        times = []
        for _ in range(100):
            t0 = time.perf_counter()
            fn()
            times.append(time.perf_counter() - t0)
        return {"time": min(times) * 1000}

    out = {}
    frame = Frame(flags=F_DATA, payload=random.Random(1).randbytes((mtu or 256) * 1024))
    SlowSlot.per_byte = 0
    for name, cipher in (("plain", None), ("encrypted", Cipher(b"benchmark"))):
        slot = on_clipboard(SlowSlot({"text": None, "n": 0, "lock": threading.Lock()}, False, 0))
        out[f"pack/{name}"] = best(
            lambda c=cipher, t=slot: FrameLink(t, ROLE_ACTIVE, c, 1).write(frame))
        out[f"unpack/{name}"] = best(
            lambda c=cipher, t=slot: FrameLink(t, ROLE_PASSIVE, c, 1).read())
    return out


# -- driver ------------------------------------------------------------------
def child(source, what, args):
    env = dict(os.environ, PYTHONPATH=source, PYTHONDONTWRITEBYTECODE="1")
    out = subprocess.run([sys.executable, os.path.abspath(__file__),
                          "--child", what, "--op", str(args.op),
                          "--mtu", str(args.mtu), "--scale", str(args.scale),
                          "--jitter", str(args.jitter), "--per-mib", str(args.per_mib)],
                         env=env, stdout=subprocess.PIPE, text=True, timeout=120, check=True)
    return json.loads(out.stdout)


def one_round(source, jobs, args):
    """Measure everything once -> {name: {metric: value}}"""
    def wanted(names):
        return [name for name in names if re.search(args.only, name)]

    results = child(source, "frames", args) if wanted(["frames"]) else {}  # CPU bound: runs alone
    for name in wanted([*VIA, *FILE_STREAMS]):  # these too need the processor
        results[name] = child(source, name, args)
    # Transfers mostly sleep, so a few can share the machine.
    names = wanted([*(LONG if args.long else ()), *TRANSFERS, *REQUESTS, *MUX_REQUESTS,
                    *NEW_STREAMS, *STREAMS])
    with ThreadPoolExecutor(jobs) as pool:
        results.update(zip(names, pool.map(lambda n: child(source, n, args), names),
                           strict=True))
    return results


def summarise(rounds):
    # Interference only ever makes CPU work slower, hence the minimum there.
    def typical(name):
        cpu_bound = name not in {*LONG, *TRANSFERS, *REQUESTS, *MUX_REQUESTS,
                                 *NEW_STREAMS, *STREAMS, *FILE_STREAMS, *VIA}
        return min if cpu_bound else statistics.median
    return {name: {m: typical(name)(r[name][m] for r in rounds) for m in metrics}
            for name, metrics in rounds[0].items()}


def extract(ref, where):
    archive = os.path.join(where, "base.tar")
    subprocess.run(["git", "-C", ROOT, "archive", "-o", archive, ref, "clipstream"], check=True)
    with tarfile.open(archive) as tar:
        tar.extractall(where, filter="data")
    return where


def report(new, base):
    """Print the results; -> names of the metrics that got worse."""
    worse = []
    for name, metrics in new.items():
        for m, value in metrics.items():
            unit, higher_better, limit = METRICS[m]
            line = f"{name:18} {value:8.2f} {unit:7}"
            if base and m in base[name]:
                old = base[name][m]
                change = value / old - 1 if old else float("inf")
                line += f" base {old:8.2f}  {change:+7.1%}"
                if (-change if higher_better else change) > limit:
                    worse.append(f"{name} {unit}")
                    line += "  WORSE"
            print(line)
    return worse


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--against", metavar="REF", help="git commit to compare with")
    ap.add_argument("--only", default="", metavar="REGEX",
                    help="measure only what has such a name, or 'frames'")
    ap.add_argument("--rounds", type=int, default=3, help="repetitions (default 3)")
    ap.add_argument("--op", type=float, default=50, metavar="MS",
                    help="time per clipboard read or write (default 50)")
    ap.add_argument("--per-mib", type=float, default=30, metavar="MS",
                    help="... and this much longer for each MiB of text. Windows and macOS need "
                         "some 30 ms, within one machine (default 30)")
    ap.add_argument("--mtu", type=int, default=0, metavar="KIB",
                    help="frame size (default: that of each version)")
    ap.add_argument("--long", action="store_true",
                    help="also measure transfers that are long enough to try larger frames")
    ap.add_argument("--scale", type=int, default=1, metavar="N",
                    help="send N times as much random and source data; needed to "
                         "fill enough large frames (default 1)")
    ap.add_argument("--jitter", type=int, default=0, metavar="PCT",
                    help="vary the time per read or write by up to this much (default 0). "
                         "With fixed times the polling of both ends can get in step, for "
                         "better or worse. Varying them avoids that, but results then "
                         "differ by 10%% or more from run to run: take 15 rounds or more")
    ap.add_argument("--child", help=argparse.SUPPRESS)
    args = ap.parse_args()
    if not 0 <= args.jitter <= 100:
        ap.error("--jitter must be from 0 to 100")
    if args.child:
        SlowSlot.jitter, SlowSlot.per_byte = args.jitter / 100, args.per_mib / 1000 / MIB
        op = args.op / 1000
        print(json.dumps(measure_frames(args.mtu) if args.child == "frames"
                         else measure_requests(args.child, op, args.mtu)
                         if args.child in REQUESTS
                         else measure_mux_requests(args.child, op, args.mtu)
                         if args.child in MUX_REQUESTS
                         else measure_new_streams(args.child, op, args.mtu)
                         if args.child in NEW_STREAMS
                         else measure_streams(args.child, op, args.mtu)
                         if args.child in STREAMS | FILE_STREAMS
                         else measure_via(args.child, op, args.mtu, args.scale)
                         if args.child in VIA
                         else measure_transfer(args.child, op, args.mtu, args.scale)))
        return 0

    jobs = max(1, min(len(TRANSFERS), (os.cpu_count() or 1) // 2))
    new, base = [], []
    with tempfile.TemporaryDirectory(prefix="clipstream_base_") as tmp:
        source = extract(args.against, tmp) if args.against else None
        for _ in range(max(1, args.rounds)):
            if source:
                base.append(one_round(source, jobs, args))
            new.append(one_round(ROOT, jobs, args))
    worse = report(summarise(new), summarise(base) if base else None)
    if worse:
        print(f"\nRegression against {args.against}: {', '.join(worse)}")
    return 1 if worse else 0


if __name__ == "__main__":
    sys.exit(main())
