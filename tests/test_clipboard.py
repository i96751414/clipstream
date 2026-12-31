"""Back ends, exercised with stand-in helpers and a stand-in Windows API."""
import ctypes
import io
import os
import subprocess
import sys
import time
from unittest import mock

from _util import main, raises

import clipstream
from clipstream import clipboard as cb, command
from clipstream.encoding import FOR, wrap
from clipstream.transport import Holds, Transport

EURO = "\N{EURO SIGN}".encode()


class _Fake(cb._CommandBackend):
    pass


def _backend(copy="pass", paste="pass"):
    b = _Fake()
    b.copy_cmd = [sys.executable, "-c", "import sys,os,time\n" + copy]
    b.paste_cmd = [sys.executable, "-c", "import sys,os,time\n" + paste]
    return b


def test_command_results():
    assert _backend(paste="print('hi', end='')").read() == b"hi"
    b = _backend(paste="sys.exit(1)")
    assert b.read() is None                # may be any failure
    for formats, data in (("print('TARGETS\\nimage/png')", b""),
                          ("print('TARGETS\\nUTF8_STRING\\nSTRING')", None),  # refused
                          ("print('\\x01\\x02')", None),  # not a list of names
                          ("print('TARGETS'); sys.exit(1)", None), ("", None)):
        b.list_cmd = [sys.executable, "-c", "import sys\n" + formats]
        assert b.read() == data, formats
    _backend(copy="assert sys.stdin.read() == 'data'").write(b"data")
    error = raises(cb.TransportBusy, _backend(copy="sys.exit(3)").write, b"x")
    assert str(error) == f"{sys.executable} exited 3"
    missing = _Fake()
    missing.copy_cmd = missing.paste_cmd = ["/nonexistent-helper"]
    for call in (missing.read, lambda: missing.write(b"x")):
        assert not isinstance(raises(cb.TransportError, call), cb.TransportBusy)


def test_mac_counter():
    now, count = 100.0, 7
    real = cb._pasteboard_counter, cb.time, command.run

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
        held, written = b"", []

        class Pipe(io.BytesIO):
            def write(self, data):
                written.append(data)

        def run(cmd, talk, seconds, **kw):
            assert cmd in (b.copy_cmd, b.paste_cmd)
            talk(mock.Mock(stdin=Pipe()) if cmd == b.copy_cmd else
                 mock.Mock(stdout=io.BytesIO(held)))
            return 0
        command.run = run
        for start_over in (lambda: b.write(b"ours"), b.read, lambda: None):
            assert b.read() is None
            now += 0.09
            assert b.read() is None
            now += 0.02
            assert b.read() == b.read() == b""  # an image, say
            held = b"text"
            start_over()
            held = b""
        assert b.read() == b""                  # it never saw the last text
        assert written == [b"ours"]
        held = b"text"
        assert b.read(2) == b.read(2) == b"te" and b.read() == b"text"

        def missing():
            raise OSError("no such library")
        for counter in (missing, lambda: lambda: None):  # no pasteboard: over ssh, say
            cb._pasteboard_counter = counter
            b = cb.MacBackend()
            assert b.token() is None and b.poll == 0.03
    finally:
        cb._pasteboard_counter, cb.time, command.run = real


def test_xclip_is_asked_for_the_formats():
    b, calls = cb.XclipBackend(), []

    def run(cmd, talk, seconds, **kw):
        calls.append(cmd[1:])
        listing = "TARGETS" in cmd
        talk(mock.Mock(stdout=io.BytesIO(b"TARGETS\nimage/png\n" if listing else b"")))
        return 0 if listing else 1
    with mock.patch.object(command, "run", run):
        assert b.read() == b""
    show = ["-selection", "clipboard", "-o"]
    assert calls == [show, [*show, "-t", "TARGETS"]]


def test_part_of_a_text():
    # Not endless, or a mistake would fill the memory.
    b = _backend(paste="for _ in range(500): sys.stdout.write('x' * 65536)")
    b.list_cmd = ["/nonexistent-helper"]        # that would be one more call for nothing
    assert b.read(1000) == b"x" * 1000
    b = _backend(paste="sys.stdout.buffer.write(b'x' + b'\\xe2\\x82\\xac' * 3)")
    text = b"x" + EURO * 3
    for n in (1, 4, 6, 4, 10, 11):              # always from the beginning
        assert b.read(n) == text[:n]
    assert b.read() == text
    b = _backend(paste="print('abc', end=''); sys.exit(1)")
    assert b.read(3) == b"abc"                  # perhaps only as we took no more
    assert b.read(4) is None and b.read() is None


def test_stuck_helper_is_killed():
    old, cb.HELPER_TIMEOUT = cb.HELPER_TIMEOUT, 0.3
    try:
        b = _backend(copy="time.sleep(30)", paste="time.sleep(30)")
        t0 = time.monotonic()
        raises(cb.TransportBusy, b.read)
        raises(cb.TransportBusy, b.write, b"x")
        assert time.monotonic() - t0 < 5
    finally:
        cb.HELPER_TIMEOUT = old


def test_helper_leaves_our_input_and_messages_alone():
    code = ("import sys; sys.path[:0] = %r\n"
            "from test_clipboard import _backend\n"
            "b = _backend(paste='print(1, file=sys.stderr); print(repr(sys.stdin.read()))')\n"
            "print(b.read().decode(), sys.stdin.read())"
            % [os.path.dirname(os.path.abspath(__file__))])
    out = subprocess.run([sys.executable, "-c", code], input=b"data", capture_output=True,
                         timeout=20)
    assert out.stdout.split() == [b"''", b"data"] and not out.stderr, out


def test_ctrl_c_also_ends_a_helper():
    if hasattr(os, "getpgrp"):  # the terminal tells the whole process group
        assert _backend(paste="print(os.getpgrp(), end='')").read() == b"%d" % os.getpgrp()


def test_selection_daemon_does_not_hold_our_stdout():
    """xclip & co. leave a process behind; `clipstream ... | tee` must end."""
    if not hasattr(os, "fork"):
        return
    code = ("import sys; sys.path[:0] = %r\n"
            "from test_clipboard import _backend\n"
            "_backend(copy='if os.fork() == 0: time.sleep(4)').write(b'x')\n"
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

    def GlobalSize(self, h):
        return len(self.mem[h])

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
    held = wrap(bytes(range(256)), FOR[b.holds])
    b.write(held)
    assert b.read() == held
    for flag in ("busy", "reject"):
        setattr(w, flag, True)
        before = len(w.mem)
        raises(cb.TransportBusy, b.write, b"x")
        assert len(w.mem) == before, "leaked global memory"
        assert w.opened == 0, "clipboard left open"
        assert not w.windows, "leaked a window"
        setattr(w, flag, False)
    w.no_windows = True
    b.write(b"no owner")  # in case this Windows accepts it
    assert b.read() == b"no owner"
    w.unreadable = True
    assert b.read() is None  # there is text, so try again
    w.clip = None
    assert b.read() == b""   # an image, say
    w.busy = True
    assert b.read() is None


def test_part_of_a_text_on_windows():
    w = _FakeWin()
    b = cb.WindowsBackend.__new__(cb.WindowsBackend)
    api = mock.Mock(wraps=ctypes, c_wchar=ctypes.c_wchar)
    b.ctypes, b.u32, b.k32 = api, w, w
    b.write(b"abcdef")
    assert b.read(2) == b"ab" and api.wstring_at.call_args.args[1] == 3  # one more, see below
    for n in (1, 5, 6, 7, 1000):                # there is no more memory than for these 6
        assert b.read(n) == b"abcdef"[:n]
    assert b.read(2) == b.read(2) == b"ab"      # always from the beginning
    # On Windows, a smiley is two characters.
    for text in (b"x" + EURO * 3, "x\N{GRINNING FACE}y".encode()):
        b.write(text)
        for n in range(1, len(text) + 2):
            assert b.read(n) == text[:n]
    b.write(b"ab\0cdef")                        # more room than text
    assert b.read(1) == b"a" and b.read(5) == b.read() == b"ab"


def test_half_a_character_on_windows():
    b = cb.WindowsBackend.__new__(cb.WindowsBackend)
    with mock.patch.object(b, "_text", lambda n: "half \ud83d"):
        assert b.read() == b.read(100) == b"half ?"


def test_what_a_back_end_is():
    for b in (cb.WindowsBackend, cb.MacBackend, cb.WlClipboardBackend, cb.XclipBackend,
              cb.XselBackend, *([] if os.name == "nt" else [cb.WaylandBackend])):
        assert issubclass(b, Transport)
        assert (b.holds, b.same_slot) == (Holds.ASCII, True)
    anything = bytes(range(256))                # what someone has copied isn't always UTF-8
    b = _backend(paste="sys.stdout.buffer.write(bytes(range(256)))")
    assert b.read() == anything and b.read(200) == anything[:200]


def test_which_back_end():
    def chosen(*installed, **env):
        with (mock.patch.object(sys, "platform", "linux"),
              mock.patch.dict(os.environ, env, clear=True),
              mock.patch.object(cb.shutil, "which", lambda name: name in installed)):
            return type(cb.get_backend())
    if os.name == "nt":
        return
    on = {"WAYLAND_DISPLAY": "/nonexistent"}    # so without the protocol we need
    assert chosen("wl-copy", "xclip", "xsel", **on) is cb.WlClipboardBackend
    assert chosen("wl-copy", "xclip", "xsel") is chosen("xclip", **on) is cb.XclipBackend
    assert chosen("wl-copy", "xsel") is cb.XselBackend
    assert chosen("wl-copy") is cb.WlClipboardBackend
    assert "install wl-clipboard" in str(raises(cb.TransportError, chosen, **on))
    with mock.patch.object(cb, "WaylandBackend", mock.Mock()) as native:
        native.shared.return_value = ours = mock.Mock()
        assert chosen("wl-copy", **on) is chosen(**on) is type(ours)
        native.shared.return_value.token.side_effect = cb.TransportBusy  # it has gone since
        assert chosen("wl-copy", **on) is cb.WlClipboardBackend
        assert chosen("wl-copy") is cb.WlClipboardBackend


def test_old_error_names():
    # Transports and callers written against them must keep working.
    assert clipstream.ClipboardError is clipstream.TransportError
    assert clipstream.ClipboardBusy is clipstream.TransportBusy


if __name__ == "__main__":
    main(globals())
