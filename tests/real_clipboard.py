"""Check the back end of this platform with the real clipboard, and the CLI over it.

Not part of run_all.py, as it overwrites what is on the clipboard. CI runs it:
    python tests/real_clipboard.py --overwrite-my-clipboard
"""
import contextlib
import os
import random
import statistics
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from clipstream.clipboard import get_backend

CLI = [sys.executable, "-m", "clipstream"]


def check_back_end():
    b = get_backend()
    for size in (10, 350_000, 1_400_000):
        times = []
        for i in range(10):
            text = f"CS4:B:{i}" + "x" * size
            t0 = time.perf_counter()
            b.write(text)
            t1 = time.perf_counter()
            assert b.read() == text
            times.append((t1 - t0, time.perf_counter() - t1))
        write, read = (statistics.median(t) * 1000 for t in zip(*times, strict=True))
        print(f"{b.name}: {size} characters: write {write:.1f} ms, read {read:.1f} ms")

    # A change by another process, as seen by polling the counter. If there is none, or
    # it misses changes, the text must still get through.
    code = ("import sys; sys.path.insert(0, sys.argv[1])\n"
            "from clipstream.clipboard import get_backend\n"
            "get_backend().write(sys.argv[2])")
    if b.name in ("windows", "macos"):
        assert b.token() is not None

    def count():
        # What macOS adds changes in any case.
        return b.token() >> 32 if b.name == "macos" else b.token()
    before = count()
    time.sleep(1)
    assert count() == before, "the counter changes by itself"
    for i in range(20):
        before = count()
        subprocess.run([sys.executable, "-c", code, ROOT, f"from outside {i}"],
                       check=True, timeout=30)
        assert before is None or count() != before, "the counter missed a change"
        assert b.read() == f"from outside {i}"
    print(f"{b.name}: counter {b.token()}, looks every {b.poll * 1000:g} ms")


@contextlib.contextmanager
def running(log):
    """-> what starts processes with their messages in the file ``log``. None of them
    outlives the block, and if one fails, the log is shown."""
    procs = []

    def start(*cmd, **kw):
        procs.append(subprocess.Popen(cmd, cwd=ROOT, stderr=log, **kw))
        return procs[-1]
    timer = threading.Timer(120, lambda: [p.kill() for p in procs])
    timer.start()
    try:
        yield start
        for p in procs:
            assert p.wait() == 0, (p.args, p.returncode)
    except BaseException:
        log.seek(0)
        print(log.read().decode(errors="replace"))
        raise
    finally:
        timer.cancel()
        for p in procs:
            p.kill()
            p.wait()


def check_transfer(data):
    with tempfile.TemporaryDirectory(prefix="clipstream_real_") as tmp:
        src, dst = os.path.join(tmp, "data.bin"), os.path.join(tmp, "out")
        with open(src, "wb") as fh:
            fh.write(data)
        t0 = time.perf_counter()
        with tempfile.TemporaryFile() as log, running(log) as start:
            start(*CLI, "recv", "--dest", dst)
            start(*CLI, "send", src)
        took = time.perf_counter() - t0
        with open(os.path.join(dst, "data.bin"), "rb") as fh:
            assert fh.read() == data
    print(f"sent {len(data)} bytes in {took:.1f} s, with connecting and closing")


def check_bootstrap(data=b"data"):
    """Paste the text of `bootstrap` into a file, and receive with that."""
    with tempfile.TemporaryDirectory(prefix="clipstream_real_") as tmp:
        clip, src = os.path.join(tmp, "clip.py"), os.path.join(tmp, "data.bin")
        subprocess.run([*CLI, "bootstrap"], cwd=ROOT, check=True, timeout=30)
        with open(clip, "w", encoding="utf-8") as fh:
            fh.write(get_backend().read())
        with open(src, "wb") as fh:
            fh.write(data)
        with tempfile.TemporaryFile() as log, running(log) as start:
            start(sys.executable, clip, "recv", "--dest", os.path.join(tmp, "out"))
            start(*CLI, "send", src)
        with open(os.path.join(tmp, "out", "data.bin"), "rb") as fh:
            assert fh.read() == data
    print("received with a pasted copy of clipstream")


def check_pipe(count=30):
    """Lines there and back, one at a time."""
    echo = [sys.executable, "-u", "-c",
            "import sys\nfor line in sys.stdin.buffer: sys.stdout.buffer.write(line);"
            " sys.stdout.buffer.flush()"]
    times = []
    with tempfile.TemporaryFile() as log, running(log) as start:
        program = start(*echo, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        start(*CLI, "pipe", "--listen", stdin=program.stdout, stdout=program.stdin)
        program.stdin.close(), program.stdout.close()
        near = start(*CLI, "pipe", stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        for i in range(count):
            line = b"line %d\n" % i
            t0 = time.perf_counter()
            near.stdin.write(line)
            near.stdin.flush()
            assert near.stdout.readline() == line
            times.append(time.perf_counter() - t0)
        near.stdin.close()
    print(f"a line there and back: {statistics.median(times[1:]) * 1000:.0f} ms")


if __name__ == "__main__":
    if sys.argv[1:] != ["--overwrite-my-clipboard"]:
        sys.exit(__doc__)
    check_back_end()
    check_transfer(b"small")
    check_transfer(random.Random(1).randbytes(8 * 1024 * 1024))
    check_pipe()
    check_bootstrap()
    print("ok")
