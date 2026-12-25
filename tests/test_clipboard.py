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
    b = _backend(paste="sys.exit(1)")
    assert b.read() is None                # may be any failure
    for formats, text in (("print('TARGETS\\nimage/png')", ""),
                          ("print('TARGETS\\nUTF8_STRING\\nSTRING')", None),  # refused
                          ("print('\\x01\\x02')", None),  # not a list of names
                          ("print('TARGETS'); sys.exit(1)", None), ("", None)):
        b.list_cmd = [sys.executable, "-c", "import sys\n" + formats]
        assert b.read() == text, formats
    _backend(copy="assert sys.stdin.read() == 'data'").write("data")
    raises(cb.TransportBusy, _backend(copy="sys.exit(3)").write, "x")
    missing = _Fake()
    missing.copy_cmd = missing.paste_cmd = ["/nonexistent-helper"]
    for call in (missing.read, lambda: missing.write("x")):
        assert not isinstance(raises(cb.TransportError, call), cb.TransportBusy)


def test_mac_counter():
    now, count = 100.0, 7
    real = cb._pasteboard_counter, cb.time

    class Clock:
        @staticmethod
        def monotonic():
            return now
    try:
        cb.time = Clock
        cb._pasteboard_counter = lambda: lambda: count
        b = cb.MacBackend()
        assert b.poll == 0.005
        seen = b.token()
        now += 0.4
        assert b.token() == seen
        count += 1
        assert b.token() != seen
        seen = b.token()
        now += 0.2                      # in case the count can't be trusted
        assert b.token() != seen

        # The count changes a moment before the text is there.
        held = b""
        b._run = lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, held)
        for start_over in (lambda: b.write("ours"), b.read, lambda: None):
            assert b.read() is None
            now += 0.09
            assert b.read() is None
            now += 0.02
            assert b.read() == b.read() == ""   # an image, say
            held = b"text"
            start_over()
            held = b""
        assert b.read() == ""                   # it never saw the last text

        def missing():
            raise OSError("no such library")
        for counter in (missing, lambda: lambda: None):  # no pasteboard: over ssh, say
            cb._pasteboard_counter = counter
            b = cb.MacBackend()
            assert b.token() is None and b.poll == 0.03
    finally:
        cb._pasteboard_counter, cb.time = real


def test_xclip_is_asked_for_the_formats():
    b, calls = cb.XclipBackend(), []

    def run(cmd, **kw):
        calls.append(cmd[1:])
        listing = cmd[-2:] == ["-t", "TARGETS"]
        return subprocess.CompletedProcess(cmd, int(not listing), b"TARGETS\nimage/png\n")
    b._run = run
    assert b.read() == ""
    show = ["-selection", "clipboard", "-o"]
    assert calls == [show, [*show, "-t", "TARGETS"]]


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
        self.busy = self.reject = self.unreadable = False
        self.opened = 0
        self.mem, self.clip = {}, None
        self.windows, self.no_windows = set(), False
        self.opened_by = self.owner = None

    def CreateWindowExW(self, *args):
        assert len(args) == 12 and args[1] == "STATIC"
        assert args[8] == -3, "a window that could be seen"  # HWND_MESSAGE
        if self.no_windows:
            return None
        hwnd = max(self.windows, default=100) + 1
        self.windows.add(hwnd)
        return hwnd

    def DestroyWindow(self, hwnd):
        assert not self.opened, "destroyed while it has the clipboard open"
        self.windows.remove(hwnd)

    def OpenClipboard(self, hwnd):
        if self.busy:
            return 0
        assert hwnd is None or hwnd in self.windows
        self.opened += 1
        self.opened_by = hwnd
        return 1

    def CloseClipboard(self):
        self.opened -= 1

    def EmptyClipboard(self):
        self.clip, self.owner = None, self.opened_by

    def IsClipboardFormatAvailable(self, _):
        return self.clip is not None

    def GetClipboardData(self, _):
        if self.unreadable:
            return None
        return self.clip

    def SetClipboardData(self, _, h):
        if self.reject or not (self.owner or self.no_windows):
            return None  # the latter as documented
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
        assert not w.windows, "leaked a window"
        setattr(w, flag, False)
    w.no_windows = True
    b.write("no owner")  # in case this Windows accepts it
    assert b.read() == "no owner"
    w.unreadable = True
    assert b.read() is None  # there is text, so try again
    w.clip = None
    assert b.read() == ""    # an image, say
    w.busy = True
    assert b.read() is None


def test_old_error_names():
    # Transports and callers written against them must keep working.
    assert clipstream.ClipboardError is clipstream.TransportError
    assert clipstream.ClipboardBusy is clipstream.TransportBusy


if __name__ == "__main__":
    main(globals())
