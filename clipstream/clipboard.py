"""Cross-platform clipboard access and the Transport abstraction.

The reliable-stream engine in ``stream.py`` talks to a :class:`Transport`,
which is just a single shared text slot with three operations:

* ``read()``  -> current text (or ``None`` if empty / unreadable)
* ``write(text)``
* ``token()`` -> a cheap monotonically-changing value when the content may
  have changed, or ``None`` if the platform can't offer one (then the engine
  falls back to comparing the text it reads).

On Windows ``token()`` is ``GetClipboardSequenceNumber()``, which lets the
engine skip the (potentially large) read when nothing changed — the main
polling-latency win. Linux/macOS back ends shell out to the usual helpers and
return ``None``.

Clipboards are shared with every other program, so "busy" is normal: back ends
raise :class:`ClipboardBusy` for failures worth retrying and a plain
:class:`ClipboardError` for permanent ones.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from typing import Optional


HELPER_TIMEOUT = 5.0  # seconds before a stuck clipboard helper is killed


class ClipboardError(RuntimeError):
    """The clipboard can't be used."""


class ClipboardBusy(ClipboardError):
    """The clipboard can't be used right now; try again."""


class Backend:
    name = "base"

    def read(self) -> Optional[str]:
        raise NotImplementedError

    def write(self, text: str) -> None:
        raise NotImplementedError

    def token(self) -> Optional[int]:
        return None


# --------------------------------------------------------------------------
# Windows: raw ctypes, with argtypes/restype set so 64-bit handles are not
# truncated.
# --------------------------------------------------------------------------
class WindowsBackend(Backend):
    name = "windows"
    CF_UNICODETEXT = 13
    GMEM_MOVEABLE = 0x0002

    def __init__(self):
        import ctypes
        from ctypes import wintypes

        self.ctypes = ctypes
        self.u32 = ctypes.WinDLL("user32", use_last_error=True)  # type: ignore[attr-defined]
        self.k32 = ctypes.WinDLL("kernel32", use_last_error=True)  # type: ignore[attr-defined]

        self.u32.OpenClipboard.argtypes = [wintypes.HWND]
        self.u32.OpenClipboard.restype = wintypes.BOOL
        self.u32.CloseClipboard.argtypes = []
        self.u32.CloseClipboard.restype = wintypes.BOOL
        self.u32.EmptyClipboard.argtypes = []
        self.u32.EmptyClipboard.restype = wintypes.BOOL
        self.u32.GetClipboardData.argtypes = [wintypes.UINT]
        self.u32.GetClipboardData.restype = wintypes.HANDLE
        self.u32.SetClipboardData.argtypes = [wintypes.UINT, wintypes.HANDLE]
        self.u32.SetClipboardData.restype = wintypes.HANDLE
        self.u32.GetClipboardSequenceNumber.argtypes = []
        self.u32.GetClipboardSequenceNumber.restype = wintypes.DWORD

        self.k32.GlobalAlloc.argtypes = [wintypes.UINT, ctypes.c_size_t]
        self.k32.GlobalAlloc.restype = wintypes.HGLOBAL
        self.k32.GlobalLock.argtypes = [wintypes.HGLOBAL]
        self.k32.GlobalLock.restype = ctypes.c_void_p
        self.k32.GlobalUnlock.argtypes = [wintypes.HGLOBAL]
        self.k32.GlobalUnlock.restype = wintypes.BOOL
        self.k32.GlobalFree.argtypes = [wintypes.HGLOBAL]
        self.k32.GlobalFree.restype = wintypes.HGLOBAL

    def _open(self, tries=10):
        import time
        for _ in range(tries):
            if self.u32.OpenClipboard(None):
                return True
            time.sleep(0.005)
        return False

    def read(self) -> Optional[str]:
        if not self._open():
            return None
        try:
            handle = self.u32.GetClipboardData(self.CF_UNICODETEXT)
            if not handle:
                return None
            ptr = self.k32.GlobalLock(handle)
            if not ptr:
                return None
            try:
                return self.ctypes.c_wchar_p(ptr).value
            finally:
                self.k32.GlobalUnlock(handle)
        finally:
            self.u32.CloseClipboard()

    def write(self, text: str) -> None:
        # Build the buffer before opening, so the clipboard is held briefly.
        buf = self.ctypes.create_unicode_buffer(text)  # adds the NUL
        size = self.ctypes.sizeof(buf)
        h = self.k32.GlobalAlloc(self.GMEM_MOVEABLE, size)
        if not h:
            raise ClipboardError("GlobalAlloc failed")
        try:
            dst = self.k32.GlobalLock(h)
            if not dst:
                raise ClipboardError("GlobalLock failed")
            self.ctypes.memmove(dst, buf, size)
            self.k32.GlobalUnlock(h)
            if not self._open():
                raise ClipboardBusy("cannot open clipboard for writing")
            try:
                self.u32.EmptyClipboard()
                if not self.u32.SetClipboardData(self.CF_UNICODETEXT, h):
                    raise ClipboardBusy("SetClipboardData failed")
                h = None  # the system owns the memory now
            finally:
                self.u32.CloseClipboard()
        finally:
            if h:
                self.k32.GlobalFree(h)

    def token(self) -> Optional[int]:
        return int(self.u32.GetClipboardSequenceNumber())


# --------------------------------------------------------------------------
# POSIX back ends: shell out to the usual helpers.
# --------------------------------------------------------------------------
class _CommandBackend(Backend):
    copy_cmd: list = []
    paste_cmd: list = []

    def _run(self, cmd, **kw):
        try:
            return subprocess.run(cmd, check=False, timeout=HELPER_TIMEOUT, **kw)
        except FileNotFoundError:
            raise ClipboardError(f"{cmd[0]} not found") from None
        except subprocess.TimeoutExpired:
            raise ClipboardBusy(f"{cmd[0]} did not respond") from None

    def read(self) -> Optional[str]:
        out = self._run(self.paste_cmd, stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        if out.returncode != 0:
            return None
        return out.stdout.decode("utf-8", "replace")

    def write(self, text: str) -> None:
        # The X11/Wayland helpers fork a daemon that keeps serving the
        # selection; don't let it inherit (and hold open) our stdout/stderr.
        p = self._run(self.copy_cmd, input=text.encode("utf-8"),
                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if p.returncode != 0:
            raise ClipboardBusy(f"{self.copy_cmd[0]} exited {p.returncode}")


class MacBackend(_CommandBackend):
    name = "macos"
    copy_cmd = ["pbcopy"]
    paste_cmd = ["pbpaste"]


class WaylandBackend(_CommandBackend):
    name = "wayland"
    # An explicit type stops wl-copy running xdg-mime on every write (3x slower).
    copy_cmd = ["wl-copy", "--type", "text/plain"]
    paste_cmd = ["wl-paste", "--no-newline"]


class XclipBackend(_CommandBackend):
    name = "xclip"
    copy_cmd = ["xclip", "-selection", "clipboard"]
    paste_cmd = ["xclip", "-selection", "clipboard", "-o"]


class XselBackend(_CommandBackend):
    name = "xsel"
    copy_cmd = ["xsel", "--clipboard", "--input"]
    paste_cmd = ["xsel", "--clipboard", "--output"]


def get_backend() -> Backend:
    """Pick the best clipboard backend for the current platform."""
    if sys.platform.startswith("win"):
        return WindowsBackend()
    if sys.platform == "darwin":
        return MacBackend()
    # Linux / BSD
    if os.environ.get("WAYLAND_DISPLAY") and shutil.which("wl-copy"):
        return WaylandBackend()
    if shutil.which("xclip"):
        return XclipBackend()
    if shutil.which("xsel"):
        return XselBackend()
    if shutil.which("wl-copy"):
        return WaylandBackend()
    raise ClipboardError(
        "no clipboard helper found; install wl-clipboard, xclip or xsel"
    )


# --------------------------------------------------------------------------
# Transport wrappers used by the stream engine.
# --------------------------------------------------------------------------
class Transport:
    def read(self) -> Optional[str]:
        raise NotImplementedError

    def write(self, text: str) -> None:
        raise NotImplementedError

    def token(self) -> Optional[int]:
        return None


class ClipboardTransport(Transport):
    def __init__(self, backend: Optional[Backend] = None):
        self.backend = backend or get_backend()

    def read(self):
        return self.backend.read()

    def write(self, text):
        self.backend.write(text)

    def token(self):
        return self.backend.token()
