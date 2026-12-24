"""Back ends, exercised with stand-in helpers and a stand-in Windows API."""
import ctypes
import os
import subprocess
import sys
import time

from _util import main, raises

import clipstream
from clipstream import clipboard as cb


class _Fake(cb._CommandBackend):
    pass


def _backend(copy="pass", paste="pass"):
    b = _Fake()
    b.copy_cmd = [sys.executable, "-c", "import sys,os,time\n" + copy]
    b.paste_cmd = [sys.executable, "-c", "import sys,os,time\n" + paste]
    return b


def test_command_results():
    assert _backend(paste="print('hi', end='')").read() == "hi"
    assert _backend(paste="sys.exit(1)").read() is None  # empty / not text
    _backend(copy="assert sys.stdin.read() == 'data'").write("data")
    raises(cb.TransportBusy, _backend(copy="sys.exit(3)").write, "x")
    missing = _Fake()
    missing.copy_cmd = missing.paste_cmd = ["/nonexistent-helper"]
    for call in (missing.read, lambda: missing.write("x")):
        assert not isinstance(raises(cb.TransportError, call), cb.TransportBusy)


def test_stuck_helper_is_killed():
    old, cb.HELPER_TIMEOUT = cb.HELPER_TIMEOUT, 0.3
    try:
        b = _backend(copy="time.sleep(30)", paste="time.sleep(30)")
        t0 = time.monotonic()
        raises(cb.TransportBusy, b.read)
        raises(cb.TransportBusy, b.write, "x")
        assert time.monotonic() - t0 < 5
    finally:
        cb.HELPER_TIMEOUT = old


def test_selection_daemon_does_not_hold_our_stdout():
    """xclip & co. leave a process behind; `clipstream ... | tee` must end."""
    if not hasattr(os, "fork"):
        return
    code = ("import sys; sys.path[:0] = %r\n"
            "from test_clipboard import _backend\n"
            "_backend(copy='if os.fork() == 0: time.sleep(4)').write('x')\n"
            "print('done')" % [os.path.dirname(os.path.abspath(__file__))])
    t0 = time.monotonic()
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, timeout=20)
    assert out.stdout.strip() == b"done", out
    assert time.monotonic() - t0 < 3


class _FakeWin:
    """Just enough user32/kernel32 for WindowsBackend's read and write."""

    def __init__(self):
        self.busy = self.reject = False
        self.opened = 0
        self.mem, self.clip = {}, None

    def OpenClipboard(self, _):
        if self.busy:
            return 0
        self.opened += 1
        return 1

    def CloseClipboard(self):
        self.opened -= 1

    def EmptyClipboard(self):
        self.clip = None

    def GetClipboardData(self, _):
        return self.clip

    def SetClipboardData(self, _, h):
        if self.reject:
            return None
        self.clip = h
        return h

    def GlobalAlloc(self, _, size):
        buf = ctypes.create_string_buffer(size)
        h = ctypes.addressof(buf)
        self.mem[h] = buf
        return h

    def GlobalLock(self, h):
        return h

    def GlobalUnlock(self, h):
        return 1

    def GlobalFree(self, h):
        del self.mem[h]


def test_windows_backend_logic():
    w = _FakeWin()
    b = cb.WindowsBackend.__new__(cb.WindowsBackend)
    b.ctypes, b.u32, b.k32 = ctypes, w, w
    b.write("CS3:abc=")
    assert b.read() == "CS3:abc="
    for flag in ("busy", "reject"):
        setattr(w, flag, True)
        before = len(w.mem)
        raises(cb.TransportBusy, b.write, "x")
        assert len(w.mem) == before, "leaked global memory"
        assert w.opened == 0, "clipboard left open"
        setattr(w, flag, False)
    w.busy = True
    assert b.read() is None


def test_old_error_names():
    # Transports and callers written against them must keep working.
    assert clipstream.ClipboardError is clipstream.TransportError
    assert clipstream.ClipboardBusy is clipstream.TransportBusy


if __name__ == "__main__":
    main(globals())
