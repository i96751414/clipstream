"""The clipboard of a Wayland compositor, without a window.

Normally only the program that has the keyboard focus may use it. For others, such as clipboard
managers, many compositors have the protocol ext-data-control-v1, or the older
wlr-data-control-unstable-v1, which differs only in its names. This is a client for both, as far
as we need it. ``wl-copy`` and ``wl-paste`` that only know the one that the compositor lacks open
a window each time instead, so everything flickers and what the user types gets lost.

On Wayland the clipboard holds no data: each paste asks the program that has copied. So a
:class:`Session` answers in a thread, for as long as we run, and `Session.hand_over` leaves a
process behind that goes on with it.
"""

from __future__ import annotations

import contextlib
import gc
import os
import selectors
import signal
import socket
import struct
import sys
import threading
import time
from typing import Optional

from .transport import TransportBusy, TransportError

assert sys.platform != "win32"  # which lacks much of what is used here

TIMEOUT = 5.0  # seconds that the compositor, or the program that has copied, may take
PIECE = 1024 * 1024  # bytes to ask a pipe for; it rarely has as many
GONE = "what was copied is no longer on the clipboard: "
NO_SIGNAL = getattr(socket, "MSG_NOSIGNAL", 0)  # but an error, if nobody receives it
MAX_FDS = 28   # that may come with one message, as in libwayland

MANAGERS = ("ext_data_control_manager_v1", "zwlr_data_control_manager_v1")
SEAT = "wl_seat"
# What text is offered as, the best first. The last three are for programs that use X11.
TEXT = ("text/plain;charset=utf-8", "text/plain", "UTF8_STRING", "STRING", "TEXT")

# Objects that always have the same number, and what they can be asked to do.
DISPLAY, REGISTRY = 1, 2
DISPLAY_SYNC, DISPLAY_GET_REGISTRY = 0, 1
REGISTRY_BIND = 0
MANAGER_CREATE_SOURCE, MANAGER_GET_DEVICE = 0, 1
DEVICE_SET_SELECTION = 0
SOURCE_OFFER, SOURCE_DESTROY = 0, 1
OFFER_RECEIVE, OFFER_DESTROY = 0, 1

# What they tell us.
DISPLAY_ERROR, DISPLAY_DELETE_ID = 0, 1
REGISTRY_GLOBAL = 0
DEVICE_OFFER, DEVICE_SELECTION, DEVICE_FINISHED, DEVICE_PRIMARY = 0, 1, 2, 3
SOURCE_SEND, SOURCE_CANCELLED = 0, 1
OFFER_TYPE = 0


def message(obj: int, request: int, *args: int | str) -> bytes:
    """A request as it goes over the wire."""
    body = b""
    for arg in args:
        if isinstance(arg, int):
            body += struct.pack("=I", arg)
        else:
            text = arg.encode() + b"\0"
            body += struct.pack("=I", len(text)) + text + b"\0" * (-len(text) % 4)
    return struct.pack("=II", obj, (8 + len(body)) << 16 | request) + body


class Args:
    """The arguments of an event, one after the other."""

    def __init__(self, body: bytes) -> None:
        self._body = body

    def number(self) -> int:
        value = struct.unpack_from("=I", self._body)[0]
        self._body = self._body[4:]
        return int(value)

    def text(self) -> str:
        size = self.number()
        value = self._body[:size].rstrip(b"\0")
        self._body = self._body[size + -size % 4:]
        return value.decode("utf-8", "replace")


class Session:
    """One connection to the compositor. If that ends, ``broken`` says why, and only another
    one helps. Raises `TransportError` if it can't be had, or lacks the protocol.

    ``lost`` is one that has ended, and closed. What it had copied is copied again, unless
    something else has been since."""

    def __init__(self, path: Optional[str] = None, lost: Optional[Session] = None) -> None:
        self.changes = 0   # how often the clipboard has got other content
        self.broken: Optional[str] = None
        self._sock = _connect(path or address())
        self._lock = threading.RLock()  # for all below, and for the order of what we send
        self._news = threading.Condition(self._lock)
        self._received = b""
        self._fds: list[int] = []           # received, for events yet to be handled
        self._last_id = REGISTRY
        self._free_ids: list[int] = []
        self._syncs: set[int] = set()       # not answered yet
        self._globals: dict[str, int] = {}  # what the compositor has -> its name for it
        self._device = 0
        self._offers: dict[int, list[str]] = {}  # -> the types it can be had as
        self._selection = 0                 # the offer of what is on the clipboard, or 0
        # What we have copied, until the compositor has forgotten it. None if we have.
        self._sources: dict[int, Optional[bytes]] = {}
        self._source = 0                    # the one that is on the clipboard, or 0
        self._pastes: dict[int, memoryview] = {}  # pipe -> what is left to write to it
        # A pipe to end the thread.
        self._stopped: Optional[int]
        self._stop: Optional[int]
        self._stopped, self._stop = os.pipe()
        self._thread = threading.Thread(target=self._run, args=(self._stopped,), daemon=True,
                                        name="clipstream-wayland")
        self._thread.start()
        try:
            self._set_up()
            if lost is not None and lost._source and not self._selection:
                self.write(lost._sources[lost._source] or b"")
        except BaseException:
            self.close()
            raise

    def _set_up(self) -> None:
        with self._lock:
            self._send(message(DISPLAY, DISPLAY_GET_REGISTRY, REGISTRY))
            self._sync()
            interface = next((m for m in MANAGERS if m in self._globals), None)
            if interface is None or SEAT not in self._globals:
                raise TransportError("the compositor has no protocol for clipboard managers")
            seat, self._manager, self._device = (self._new_id() for _ in range(3))
            self._send(
                message(REGISTRY, REGISTRY_BIND, self._globals[SEAT], SEAT, 1, seat),
                message(REGISTRY, REGISTRY_BIND, self._globals[interface], interface, 1,
                        self._manager),
                message(self._manager, MANAGER_GET_DEVICE, self._device, seat))
            self._sync()  # by then we know what is on the clipboard

    # -- for any thread ----------------------------------------------------------
    def read(self, n: Optional[int]) -> Optional[bytes]:
        """The text on the clipboard, or at most its first ``n`` bytes. b"" if there is none.
        None if it has just been replaced."""
        with self._lock:
            self._check()
            before = self.changes
            types = self._offers.get(self._selection, [])
            best = next((t for t in TEXT if t in types), None)
            if best is None:
                return b""
            source, sink = os.pipe()
            try:
                self._send(message(self._selection, OFFER_RECEIVE, best), fd=sink)
            except BaseException:
                os.close(source)
                raise
            finally:
                os.close(sink)
        data = _read_all(source, n)
        if not data:
            # Perhaps only as whoever had copied it was no longer asked.
            self._sync()
            if self.changes != before:
                return None
        return data

    def write(self, data: bytes) -> None:
        with self._lock:
            self._check()
            source = self._new_id()
            self._sources[source] = data
            self._send(message(self._manager, MANAGER_CREATE_SOURCE, source),
                       *(message(source, SOURCE_OFFER, t) for t in TEXT),
                       message(self._device, DEVICE_SET_SELECTION, source))
            self._source = source
            self._sync()  # by then ``changes`` includes this one

    def close(self) -> None:
        """What we have copied is gone then."""
        self._end_thread()
        self._close_files()

    def abandon(self) -> None:
        """In a process that was forked, instead of `close`: the thread is only in the other
        one, which goes on using all this."""
        self._close_files()

    def hand_over(self) -> None:
        """Instead of `close`. If what we have copied is still on the clipboard, a copy of this
        process stays behind until something else is, as with ``wl-copy``. It keeps nothing
        else open, and is in nobody's way. Raises `TransportError` if that isn't possible."""
        try:
            self._end_thread()
            # The copy goes on with our connection, so nobody else may use that any more. We
            # keep the lock, or in the copy it could belong to a thread that isn't there.
            with self._lock:
                lost, self.broken = self.broken, self.broken or "closed"
                self._news.notify_all()  # some other thread may wait for an answer
                if lost and self._source:
                    raise TransportError(f"{GONE}lost the Wayland compositor: {lost}")
                if not lost and (self._source or self._pastes):
                    self._leave_behind()
        finally:
            self.close()

    def _end_thread(self) -> None:
        if self._stop is not None:
            # Closing it is not enough, as a forked process may have it open too.
            os.write(self._stop, b"\0")
            self._thread.join(TIMEOUT)

    def _close_files(self) -> None:
        self._sock.close()
        for fd in (self._stop, self._stopped, *self._pastes, *self._fds):
            if fd is not None:
                os.close(fd)
        self._stop = self._stopped = None
        self._pastes, self._fds = {}, []

    def _leave_behind(self) -> None:
        why = "it can't start another process"
        try:
            child = os.fork()
            if child == 0:
                status = 1
                try:
                    self._detach()  # what may fail, as long as our program can hear of it
                    # Once more, or it would have to wait for the one that stays.
                    if os.fork() == 0:
                        self._serve(None)
                    status = 0
                finally:
                    os._exit(status)
            if os.waitpid(child, 0)[1] == 0:
                return
        except ChildProcessError:  # the program ignores SIGCHLD, so we can't know
            return
        except (OSError, RuntimeError) as e:  # Python 3.12.0 to 3.12.2 refuse as they end
            why = str(e)
        raise TransportError(GONE + why)

    def _detach(self) -> None:
        """In a copy of this process: keep only what is needed to serve what we have copied."""
        gc.disable()  # or it might close files of the program whose numbers are ours by then
        os.setsid()  # Ctrl+C and closing the terminal are not for us
        os.chdir("/")
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            signal.signal(sig, signal.SIG_DFL)
        signal.signal(signal.SIGPIPE, signal.SIG_IGN)
        ours = {self._sock.fileno(), *self._pastes, *self._fds}
        null = os.open(os.devnull, os.O_RDWR)
        for fd in {0, 1, 2} - ours:  # ours if it was closed when the program was started
            os.dup2(null, fd)
        start = 3
        for fd in sorted(ours - {0, 1, 2}):
            os.closerange(start, fd)
            start = fd + 1
        os.closerange(start, os.sysconf("SC_OPEN_MAX"))

    # -- requests, with the lock held --------------------------------------------
    def _new_id(self) -> int:
        if self._free_ids:
            return self._free_ids.pop()
        self._last_id += 1  # it has to be the next one
        return self._last_id

    def _send(self, *messages: bytes, fd: Optional[int] = None) -> None:
        data = b"".join(messages)
        try:
            if fd is not None:
                # Unlike this, `socket.send_fds` ignores the flags.
                rights = (socket.SOL_SOCKET, socket.SCM_RIGHTS, struct.pack("=i", fd))
                data = data[self._sock.sendmsg([data], [rights], NO_SIGNAL):]
            self._sock.sendall(data, NO_SIGNAL)
        except OSError as e:
            self.broken = self.broken or str(e)
            self._news.notify_all()  # some other thread may wait for an answer
            raise TransportBusy(f"lost the Wayland compositor: {self.broken}") from None

    def _check(self) -> None:
        if self.broken:
            raise TransportBusy(f"lost the Wayland compositor: {self.broken}")

    def _sync(self) -> None:
        """Wait until the compositor has done all we have asked for, and we know the result."""
        with self._lock:
            sync = self._new_id()
            self._syncs.add(sync)
            self._send(message(DISPLAY, DISPLAY_SYNC, sync))
            self._news.wait_for(lambda: sync not in self._syncs or self.broken, TIMEOUT)
            self._check()
            if sync in self._syncs:
                raise TransportBusy("the Wayland compositor did not respond")

    # -- the thread --------------------------------------------------------------
    def _run(self, stopped: int) -> None:
        why = "internal error"  # which Python shows
        # Someone who stops reading must not end a program that has reset what Python does.
        signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGPIPE})
        try:
            self._serve(stopped)
            why = ""
        except (OSError, struct.error, TransportBusy) as e:
            why = self.broken or str(e)
        finally:
            if why:
                with self._lock:
                    self.broken = why
                    self._news.notify_all()

    def _serve(self, stopped: Optional[int]) -> None:
        """Handle events and pastes until there is something in ``stopped``. Without it, until
        something else is on the clipboard, and everyone has got what they have asked for before."""
        with selectors.PollSelector() as ready:  # unlike epoll, it takes any file
            ready.register(self._sock, selectors.EVENT_READ)
            if stopped is not None:
                ready.register(stopped, selectors.EVENT_READ)
            while stopped is not None or self._source or self._pastes:
                for fd in self._pastes.keys() - ready.get_map().keys():
                    ready.register(fd, selectors.EVENT_WRITE)
                patient = stopped is not None or self._source
                if not patient and self._sock in ready.get_map():
                    ready.unregister(self._sock)  # or news could keep us for a paste that hangs
                events = ready.select(None if patient else TIMEOUT)
                if not events:
                    return
                for key, _ in events:
                    if key.fd == stopped:
                        return
                    if key.fileobj is self._sock:
                        self._receive()
                    elif not self._paste(key.fd):
                        ready.unregister(key.fd)
                        os.close(key.fd)

    def _paste(self, fd: int) -> bool:
        """Write as much as fits -> whether there is more"""
        try:
            left = self._pastes[fd][os.write(fd, self._pastes[fd]):]
        except BlockingIOError:
            return True
        except OSError:  # they have seen enough
            left = memoryview(b"")
        self._pastes[fd] = left
        if not left:
            del self._pastes[fd]
        return bool(left)

    def _receive(self) -> None:
        data, fds, _, _ = socket.recv_fds(self._sock, 65536, MAX_FDS)
        if not data:
            raise ConnectionResetError("it has closed the connection")
        for fd in fds:
            os.set_inheritable(fd, False)
        with self._lock:
            self._fds += fds
            self._received += data
            while len(self._received) >= 8:
                obj, head = struct.unpack_from("=II", self._received)
                size = head >> 16
                if size < 8:
                    raise ConnectionAbortedError("it has sent nonsense")
                if len(self._received) < size:
                    break
                body, self._received = self._received[8:size], self._received[size:]
                self._on_event(obj, head & 0xFFFF, Args(body))
            self._news.notify_all()

    def _on_event(self, obj: int, event: int, args: Args) -> None:
        if obj == DISPLAY:
            self._on_display(event, args)
        elif obj == REGISTRY:
            if event == REGISTRY_GLOBAL:
                name, interface = args.number(), args.text()
                self._globals.setdefault(interface, name)
        elif obj == self._device:
            self._on_device(event, args)
        elif obj in self._syncs:
            self._syncs.remove(obj)
        elif obj in self._sources:
            self._on_source(obj, event)
        elif obj in self._offers and event == OFFER_TYPE:
            self._offers[obj].append(args.text())

    def _on_display(self, event: int, args: Args) -> None:
        if event == DISPLAY_ERROR:
            args.number(), args.number()  # the object, and a code
            raise ConnectionAbortedError(args.text())
        if event == DISPLAY_DELETE_ID:
            gone = args.number()
            self._sources.pop(gone, None)
            self._free_ids.append(gone)

    def _on_device(self, event: int, args: Args) -> None:
        if event == DEVICE_OFFER:
            self._offers[args.number()] = []
        elif event == DEVICE_SELECTION:
            self._forget(self._selection)
            self._selection = args.number()
            self.changes += 1
        elif event == DEVICE_PRIMARY:  # what is selected with the mouse
            self._forget(args.number())
        elif event == DEVICE_FINISHED:
            raise ConnectionAbortedError("the seat is gone")

    def _forget(self, offer: int) -> None:
        if self._offers.pop(offer, None) is not None:
            self._send(message(offer, OFFER_DESTROY))

    def _on_source(self, source: int, event: int) -> None:
        if event == SOURCE_SEND:
            if not self._fds:
                raise ConnectionAbortedError("too many open files for someone's paste")
            fd = self._fds.pop(0)
            os.set_blocking(fd, False)
            self._pastes[fd] = memoryview(self._sources[source] or b"")
        elif event == SOURCE_CANCELLED and self._sources[source] is not None:
            # Something else is on the clipboard. KWin says so twice if that is ours too.
            self._sources[source] = None
            if source == self._source:
                self._source = 0
            self._send(message(source, SOURCE_DESTROY))


def address() -> str:
    """The socket of the compositor, as the environment has it."""
    return os.path.join(os.environ.get("XDG_RUNTIME_DIR", ""),
                        os.environ.get("WAYLAND_DISPLAY", ""))


def _connect(path: str) -> socket.socket:
    if not os.path.isabs(path):  # in the current folder, it could be anyone's
        raise TransportError("no Wayland compositor: XDG_RUNTIME_DIR isn't set")
    sock = socket.socket(socket.AF_UNIX)
    sock.settimeout(TIMEOUT)
    try:
        sock.connect(path)
    except OSError as e:
        sock.close()
        raise TransportError(f"no Wayland compositor: {e}") from None
    return sock


def _read_all(source: int, n: Optional[int]) -> bytes:
    """What comes out of the pipe, or at most the first ``n`` bytes. Closes it."""
    end = time.monotonic() + TIMEOUT
    parts, size = [], 0
    with contextlib.closing(os.fdopen(source, "rb", buffering=0)) as pipe, \
            selectors.PollSelector() as ready:
        ready.register(pipe, selectors.EVENT_READ)
        while n is None or size < n:
            if not ready.select(max(0.0, end - time.monotonic())):
                raise TransportBusy("the program that has copied did not respond")
            part = pipe.read(PIECE if n is None else min(n - size, PIECE))
            if not part:
                break
            parts.append(part)
            size += len(part)
    return b"".join(parts)
