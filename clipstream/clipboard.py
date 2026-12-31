"""Cross-platform clipboard access: a `Transport` for each platform.

On Windows, macOS and most Wayland compositors ``token()`` is a change counter, which lets
the engine skip the (potentially large) read when nothing changed — the main
polling-latency win. The other Linux back ends return ``None``. They and the one for macOS
shell out to the usual helpers. See ``transport.py`` for the contract, including
which errors to raise.
"""

from __future__ import annotations

import atexit
import contextlib
import functools
import logging
import os
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from typing import Optional

from . import command
from .transport import Holds, Transport, TransportBusy, TransportError

log = logging.getLogger("clipstream")

HELPER_TIMEOUT = 5.0  # seconds before a stuck clipboard helper is killed
FAST_POLL = 0.005     # with a change counter: while nothing changes, looking is cheap


class Backend(Transport):
    """A clipboard. It holds text, which is UTF-8 here, but someone may have copied anything."""
    name = "base"
    poll = 0.03  # seconds between looks at the clipboard, unless told otherwise
    holds = Holds.ASCII


# --------------------------------------------------------------------------
# Windows: raw ctypes, with argtypes/restype set so 64-bit handles are not
# truncated.
# --------------------------------------------------------------------------
class WindowsBackend(Backend):
    name = "windows"
    poll = FAST_POLL
    CF_UNICODETEXT = 13
    GMEM_MOVEABLE = 0x0002
    HWND_MESSAGE = -3  # as the parent: for a window that is never shown

    def __init__(self) -> None:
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
        self.u32.IsClipboardFormatAvailable.argtypes = [wintypes.UINT]
        self.u32.IsClipboardFormatAvailable.restype = wintypes.BOOL
        self.u32.SetClipboardData.argtypes = [wintypes.UINT, wintypes.HANDLE]
        self.u32.SetClipboardData.restype = wintypes.HANDLE
        self.u32.CreateWindowExW.argtypes = [
            wintypes.DWORD, wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD,
            ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_int,
            wintypes.HWND, wintypes.HMENU, wintypes.HINSTANCE, wintypes.LPVOID]
        self.u32.CreateWindowExW.restype = wintypes.HWND
        self.u32.DestroyWindow.argtypes = [wintypes.HWND]
        self.u32.DestroyWindow.restype = wintypes.BOOL
        self.u32.GetClipboardSequenceNumber.argtypes = []
        self.u32.GetClipboardSequenceNumber.restype = wintypes.DWORD

        self.k32.GlobalAlloc.argtypes = [wintypes.UINT, ctypes.c_size_t]
        self.k32.GlobalAlloc.restype = wintypes.HGLOBAL
        self.k32.GlobalSize.argtypes = [wintypes.HGLOBAL]
        self.k32.GlobalSize.restype = ctypes.c_size_t
        self.k32.GlobalLock.argtypes = [wintypes.HGLOBAL]
        self.k32.GlobalLock.restype = ctypes.c_void_p
        self.k32.GlobalUnlock.argtypes = [wintypes.HGLOBAL]
        self.k32.GlobalUnlock.restype = wintypes.BOOL
        self.k32.GlobalFree.argtypes = [wintypes.HGLOBAL]
        self.k32.GlobalFree.restype = wintypes.HGLOBAL

    def _open(self, owner: Optional[int] = None, tries: int = 10) -> bool:
        for _ in range(tries):
            if self.u32.OpenClipboard(owner):
                return True
            time.sleep(0.005)
        return False

    def read(self, n: Optional[int] = None) -> Optional[bytes]:
        text = self._text(n)
        # It may have half a character, which can't be encoded: copied like that, or cut.
        return None if text is None else text.encode("utf-8", "replace")[:n]

    def _text(self, n: Optional[int]) -> Optional[str]:
        """All of it, or enough for ``n`` bytes."""
        if not self._open():
            return None
        try:
            if not self.u32.IsClipboardFormatAvailable(self.CF_UNICODETEXT):
                return ""
            handle = self.u32.GetClipboardData(self.CF_UNICODETEXT)
            if not handle:
                return None
            ptr = self.k32.GlobalLock(handle)
            if not ptr:
                return None
            try:
                if n is None:
                    return self.ctypes.c_wchar_p(ptr).value
                room = self.k32.GlobalSize(handle) // self.ctypes.sizeof(self.ctypes.c_wchar)
                # One more, as we may cut the last character in half.
                return self.ctypes.wstring_at(ptr, min(room, n + 1)).partition("\0")[0]
            finally:
                self.k32.GlobalUnlock(handle)
        finally:
            self.u32.CloseClipboard()

    @contextlib.contextmanager
    def _owner(self) -> Iterator[Optional[int]]:
        """A window to own the clipboard while we write: as documented, SetClipboardData
        fails if EmptyClipboard was called without one. (If we can't have one, try
        anyway.) It must not outlive the write: other programs that empty the
        clipboard send its owner a message, and we don't handle any."""
        hwnd = self.u32.CreateWindowExW(0, "STATIC", None, 0, 0, 0, 0, 0,
                                        self.HWND_MESSAGE, None, None, None)
        try:
            yield hwnd
        finally:
            if hwnd:
                self.u32.DestroyWindow(hwnd)

    def write(self, data: bytes) -> None:
        # Build the buffer before opening, so the clipboard is held briefly.
        buf = self.ctypes.create_unicode_buffer(data.decode("utf-8"))  # adds the NUL
        size = self.ctypes.sizeof(buf)
        h = self.k32.GlobalAlloc(self.GMEM_MOVEABLE, size)
        if not h:
            raise TransportError("GlobalAlloc failed")
        try:
            dst = self.k32.GlobalLock(h)
            if not dst:
                raise TransportError("GlobalLock failed")
            self.ctypes.memmove(dst, buf, size)
            self.k32.GlobalUnlock(h)
            with self._owner() as owner:
                if not self._open(owner):
                    raise TransportBusy("cannot open clipboard for writing")
                try:
                    self.u32.EmptyClipboard()
                    if not self.u32.SetClipboardData(self.CF_UNICODETEXT, h):
                        raise TransportBusy("SetClipboardData failed")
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
    copy_cmd: list[str] = []
    paste_cmd: list[str] = []
    list_cmd: list[str] = []   # shows the available formats, if paste_cmd may fail for
                               # lack of text

    @staticmethod
    def _run(cmd: list[str], talk: command.Talk, stdin: int, stdout: int) -> int:
        """Run it, and ``talk`` to it meanwhile -> its exit status"""
        try:
            return command.run(cmd, talk, HELPER_TIMEOUT, own_group=False, stdin=stdin,
                               stdout=stdout, stderr=subprocess.DEVNULL)
        except FileNotFoundError:
            raise TransportError(f"{cmd[0]} not found") from None
        except subprocess.TimeoutExpired:
            raise TransportBusy(f"{cmd[0]} did not respond") from None

    def read(self, n: Optional[int] = None) -> Optional[bytes]:
        code, data = self._output(self.paste_cmd, n)
        if code != 0 and (n is None or len(data) < n):  # else because we have stopped reading
            return b"" if self._no_text() else None
        return data

    def _output(self, cmd: list[str], n: Optional[int]) -> tuple[int, bytes]:
        """-> (exit status, all that it prints, or at most the first ``n`` bytes)"""
        got: list[bytes] = []
        code = self._run(cmd, command.into(got, n), stdin=subprocess.DEVNULL,
                         stdout=subprocess.PIPE)
        return code, got[0]

    def _no_text(self) -> bool:
        """True if there is something, but no text. False if we can't tell."""
        if not self.list_cmd:
            return False
        code, formats = self._output(self.list_cmd, None)
        return (code == 0 and b"TARGETS" in formats  # always in the list
                and b"STRING" not in formats)

    def write(self, data: bytes) -> None:
        # The X11/Wayland helpers fork a daemon that keeps serving the
        # selection; don't let it inherit (and hold open) our stdout/stderr.
        code = self._run(self.copy_cmd, command.feed(data), stdin=subprocess.PIPE,
                         stdout=subprocess.DEVNULL)
        if code != 0:
            raise TransportBusy(f"{self.copy_cmd[0]} exited {code}")


def _pasteboard_counter() -> Callable[[], Optional[int]]:
    """-> what reads ``NSPasteboard.generalPasteboard.changeCount``. Raises OSError or
    AttributeError if that isn't available."""
    import ctypes

    objc = ctypes.CDLL("/usr/lib/libobjc.A.dylib")
    ctypes.CDLL("/System/Library/Frameworks/AppKit.framework/AppKit")
    ptr = ctypes.c_void_p
    objc.objc_getClass.argtypes = objc.sel_registerName.argtypes = [ctypes.c_char_p]
    objc.objc_getClass.restype = objc.sel_registerName.restype = ptr
    objc.objc_autoreleasePoolPush.argtypes = []
    objc.objc_autoreleasePoolPush.restype = ptr
    objc.objc_autoreleasePoolPop.argtypes = [ptr]
    objc.objc_autoreleasePoolPop.restype = None
    # It has to be called with the signature of the method.
    get_object = ctypes.CFUNCTYPE(ptr, ptr, ptr)(("objc_msgSend", objc))
    get_long = ctypes.CFUNCTYPE(ctypes.c_long, ptr, ptr)(("objc_msgSend", objc))
    pasteboard_class = objc.objc_getClass(b"NSPasteboard")
    general = objc.sel_registerName(b"generalPasteboard")
    change_count = objc.sel_registerName(b"changeCount")

    def read() -> Optional[int]:
        pool = objc.objc_autoreleasePoolPush()
        try:
            pasteboard = get_object(pasteboard_class, general)
            return get_long(pasteboard, change_count) if pasteboard else None
        finally:
            objc.objc_autoreleasePoolPop(pool)
    return read


class MacBackend(_CommandBackend):
    name = "macos"
    copy_cmd = ["pbcopy"]
    paste_cmd = ["pbpaste"]
    RECHECK = 0.5  # seconds after which token() changes in any case
    NO_TEXT = 0.1  # seconds without text until we believe it

    def __init__(self) -> None:
        self._empty_since: Optional[float] = None
        self._counter: Optional[Callable[[], Optional[int]]] = None
        with contextlib.suppress(OSError, AttributeError):
            self._counter = _pasteboard_counter()
        if self.token() is not None:
            self.poll = FAST_POLL

    def read(self, n: Optional[int] = None) -> Optional[bytes]:
        data = super().read(n)
        if data != b"":
            self._empty_since = None
            return data
        # Programs clear the pasteboard, which changes the count, and then set the text.
        # In between, that must not pass for a frame that got lost, or we would overwrite
        # the peer's.
        now = time.monotonic()
        if self._empty_since is None:
            self._empty_since = now
        return b"" if now - self._empty_since >= self.NO_TEXT else None

    def write(self, data: bytes) -> None:
        super().write(data)
        self._empty_since = None

    def token(self) -> Optional[int]:
        count = self._counter() if self._counter else None
        if count is None:
            return None
        # In case a program changes the text without a new count, look at it now and then
        # even if the count stands still.
        return (count << 32) + int(time.monotonic() / self.RECHECK)


if sys.platform != "win32":
    from . import wayland

    class WaylandBackend(Backend):
        """For compositors that let programs without a window use the clipboard."""
        name = "wayland"
        poll = FAST_POLL

        def __init__(self, path: Optional[str] = None) -> None:
            self._path = path or wayland.address()
            self._session: Optional[wayland.Session] = wayland.Session(self._path)
            self._lock = threading.Lock()  # several connections may share this
            self._ending = False
            atexit.register(self._exit)
            os.register_at_fork(after_in_child=self._forked)

        @classmethod
        @functools.cache
        def shared(cls, path: str) -> WaylandBackend:
            """The same one each time, as each has a thread and lasts until the process ends."""
            return cls(path)

        def _live(self) -> wayland.Session:
            with self._lock:
                session = self._session
                if session is None or session.broken:  # perhaps the compositor was restarted
                    if self._ending:  # or what we have handed over would be lost again
                        raise TransportBusy("the program is ending")
                    if session is not None:
                        session.close()  # first, or what it has copied would still be there
                    try:
                        self._session = session = wayland.Session(self._path, session)
                    except TransportError as e:
                        raise TransportBusy(str(e)) from None
                return session

        def read(self, n: Optional[int] = None) -> Optional[bytes]:
            return self._live().read(n)

        def write(self, data: bytes) -> None:
            self._live().write(data)

        def token(self) -> tuple[wayland.Session, int]:
            session = self._live()  # only once, as another thread may replace it
            return session, session.changes

        def close(self) -> None:
            with self._lock:
                session, self._session = self._session, None
            if session is not None:
                session.hand_over()  # or the peer might miss the last frame

        def _exit(self) -> None:
            self._ending = True
            try:
                self.close()
            except TransportError as e:
                log.warning("warning: %s. Call close() before the program ends", e)

        def _forked(self) -> None:
            """In the new process: some other thread may have held the lock."""
            self._lock = threading.Lock()
            session, self._session = self._session, None
            if session is not None:
                session.abandon()


class WlClipboardBackend(_CommandBackend):
    """For other compositors, such as GNOME's. These helpers open a window there each time."""
    name = "wl-clipboard"
    # An explicit type stops wl-copy running xdg-mime on every write (3x slower).
    copy_cmd = ["wl-copy", "--type", "text/plain"]
    paste_cmd = ["wl-paste", "--no-newline"]


class XclipBackend(_CommandBackend):
    name = "xclip"
    copy_cmd = ["xclip", "-selection", "clipboard"]
    paste_cmd = ["xclip", "-selection", "clipboard", "-o"]
    list_cmd = ["xclip", "-selection", "clipboard", "-o", "-t", "TARGETS"]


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
    if sys.platform != "win32" and os.environ.get("WAYLAND_DISPLAY"):  # the former for mypy
        with contextlib.suppress(TransportError):
            backend = WaylandBackend.shared(wayland.address())
            backend.token()  # the compositor may have gone since the last time
            return backend
        if shutil.which("wl-copy"):
            return WlClipboardBackend()
    if shutil.which("xclip"):
        return XclipBackend()
    if shutil.which("xsel"):
        return XselBackend()
    if shutil.which("wl-copy"):
        return WlClipboardBackend()
    raise TransportError(
        "no clipboard helper found; install wl-clipboard, xclip or xsel"
    )
