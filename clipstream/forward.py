"""Port forwarding: TCP connections of programs on one side, to services that the other
side can reach.

A :class:`Door` accepts connections on this machine, and each becomes a stream of a
:class:`Mux`. The other side connects it to the target, if its :class:`AllowList` permits
that."""

from __future__ import annotations

import contextlib
import errno
import ipaddress
import logging
import socket
import struct
import sys
import threading
import time
import unicodedata
from collections.abc import Callable, Iterable, Sequence
from typing import NamedTuple, Optional, TypeVar

from . import socks
from .mux import MAX_STREAMS, Mux, Stream, StreamError
from .stream import Connection, ConnectionError

log = logging.getLogger("clipstream")

A = TypeVar("A")
R = TypeVar("R")

LOCAL = "127.0.0.1"
CONNECT_TIMEOUT = 15.0       # for each address of a target
HANDSHAKE_TIMEOUT = 30.0     # for a program to say what it wants
HANG_UP_TIMEOUT = 2.0        # for a program we refuse to hang up too
LAST_ANSWER_TIMEOUT = 5.0    # to pass on what a broken connection had still received,
                             # since the other end last took some
CHECK = 0.5                  # how often to see whether a stream has failed
CHUNK = 64 * 1024
MAX_HOST = 255
SO_NP_EXTENSIONS = 0x1083    # macOS, from its sys/socket.h
SONPX_SETOPTSHUT = 1
SO_NWRITE = 0x1024           # the same


class Target(NamedTuple):
    host: str
    port: int

    def __str__(self) -> str:
        return f"[{self.host}]:{self.port}" if ":" in self.host else f"{self.host}:{self.port}"

    @classmethod
    def parse(cls, text: str) -> Target:
        """From ``HOST:PORT``, with an IPv6 address in brackets. Raises `ValueError`."""
        host, port = _split(text)
        return cls(_host(host), _port(port))


class AllowList:
    """What the peer may connect to. ``patterns`` are targets where ``*`` can stand for the
    port, the host, or the first labels of a host name, as in ``*.corp.example:443``.

    They are compared with the target as it was requested, not with its address."""

    def __init__(self, patterns: Iterable[str] = (), everything: bool = False) -> None:
        self._patterns = [self._parse(p) for p in patterns]
        self.everything = everything or ("*", None) in self._patterns

    @staticmethod
    def _parse(text: str) -> tuple[str, Optional[int]]:
        """Raises `ValueError`."""
        host, port = _split(text)
        if host.startswith("*."):
            domain = _host(host[2:])
            if ":" in domain:
                raise ValueError(f"{host!r} is not a valid host")
            host = f"*.{domain}"
        elif host != "*":
            host = _host(host)
        return host.lower(), None if port == "*" else _port(port)

    def permits(self, target: Target) -> bool:
        return self.everything or any(
            port in (None, target.port) and _matches(pattern, target.host.lower())
            for pattern, port in self._patterns)


def _matches(pattern: str, host: str) -> bool:
    if pattern.startswith("*."):
        # An IPv6 address is no name, but can end like one: ::ffff:1.2.3.4
        return host.endswith(pattern[1:]) and ":" not in host
    return pattern in ("*", host)


def _split(text: str) -> tuple[str, str]:
    host, colon, port = text.rpartition(":")
    if not colon:
        raise ValueError(f"{text!r} is not HOST:PORT")
    return host, port


def _host(text: str) -> str:
    """Check a host as it was requested, by the user or the peer. It is also safe to show."""
    # Looking up a name does this too, and may so turn other characters into those we refuse.
    text = unicodedata.normalize("NFKC", text)
    if text.startswith("[") and text.endswith("]"):
        try:
            if "%" in text:  # may be followed by anything
                raise ValueError
            return str(ipaddress.IPv6Address(text[1:-1]))
        except ValueError:
            raise ValueError(f"{text!r} is not an IPv6 address") from None
    if ":" in text:
        raise ValueError(f"{text!r} is not a valid host; an IPv6 address needs [brackets]")
    if (not text.isprintable() or any(c in text for c in " */%[]")
            or text.startswith(".") or not 0 < len(text.encode()) <= MAX_HOST):
        raise ValueError(f"{text!r} is not a valid host")
    return text


def _port(text: str) -> int:
    if not (text.isascii() and text.isdigit() and len(text) <= 5 and 1 <= int(text) <= 65535):
        raise ValueError(f"{text!r} is not a port")
    return int(text)


class Door:
    """A port on this machine only, for programs to connect to. They get to ``target``; if
    that is None, this is a SOCKS5 proxy and they name it themselves.

    Programs are refused until `open`, or on macOS, they wait to be connected. If we accepted
    them, requests could pile up while we wait for the peer, and be carried out much later,
    when nobody expects that any more."""

    def __init__(self, port: int, target: Optional[Target] = None) -> None:
        self.target = target
        self.sock = socket.socket()
        try:
            if sys.platform != "win32":  # there, this would let others take the port
                self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.sock.bind((LOCAL, port))
        except OSError as e:
            self.sock.close()
            raise OSError(f"can't listen on port {port}: {_why(e)}") from None
        self.port = self.sock.getsockname()[1]

    def open(self) -> None:
        try:
            if self.target is not None:  # those that we accept then start like this, but on macOS
                _reset_on_close(self.sock, True)
            self.sock.listen(MAX_STREAMS)
        except OSError as e:
            raise OSError(f"can't listen on port {self.port}: {_why(e)}") from None

    def __str__(self) -> str:
        return f"{LOCAL}:{self.port} -> {self.target or 'any target (SOCKS5)'}"


def forward(conn: Connection, doors: Sequence[Door], allowed: AllowList,
            on_ready: Callable[[], None] = lambda: None) -> None:
    """Serve ``doors``, and connect the peer to the targets that are ``allowed``. Calls
    ``on_ready`` once the peer has shown that it does the same.

    Returns if the peer ends the connection properly. On any failure the peer is told, and
    no program can take what it got for everything: its connection is reset."""
    mux = Mux(conn)
    try:
        mux.wait_ready()
        for door in doors:
            door.open()
        on_ready()
        slots = threading.BoundedSemaphore(MAX_STREAMS)
        for door in doors:
            _start(_serve_door, mux, door, slots)
        _serve_peer(mux, allowed)
        mux.close()
    except BaseException as e:
        mux.abort("interrupted" if isinstance(e, KeyboardInterrupt) else _why(e))
        raise


def _start(fn: Callable[..., None], *args: object) -> None:
    # Daemons, as nothing can interrupt some of what they wait for.
    threading.Thread(target=fn, args=args, name="clipstream-forward", daemon=True).start()


# -- for our programs ----------------------------------------------------------
def _serve_door(mux: Mux, door: Door, slots: threading.BoundedSemaphore) -> None:
    def serve_program(sock: socket.socket) -> None:
        try:
            with sock:
                _serve_program(mux, door, sock)
        except (RuntimeError, OSError, ValueError) as e:  # most of ours are RuntimeErrors
            log.warning("can't serve a program on port %d: %s", door.port, _why(e))
        finally:
            slots.release()

    while True:
        try:
            sock, _ = door.sock.accept()
        except OSError as e:
            log.warning("can't accept a connection: %s", _why(e))
            time.sleep(1)  # there may be too many open files
            continue
        if door.target is not None:
            with contextlib.suppress(OSError):  # then `_relay` will find out
                _reset_on_close(sock, True)
        slots.acquire()  # meanwhile, more programs wait to be accepted
        try:
            _start(serve_program, sock)
        except RuntimeError as e:  # too many threads
            log.warning("can't serve a program on port %d: %s", door.port, e)
            with sock, contextlib.suppress(OSError):
                _reset_on_close(sock, True)
            slots.release()


def _serve_program(mux: Mux, door: Door, sock: socket.socket) -> None:
    if door.target is not None:
        target, stream = door.target, mux.open(str(door.target).encode())
    else:
        # The program has to know whether this works before it sends anything. Until then,
        # close the connection normally, as a reset could overtake our reply.
        sock.settimeout(HANDSHAKE_TIMEOUT)
        try:
            target = Target(*socks.read_request(sock))
            try:
                target = Target.parse(str(target))
            except ValueError:
                socks.reply(sock, socks.FAILED)
                raise
        except (socks.SocksError, ValueError):
            _hang_up(sock)
            raise
        try:
            stream = mux.open(str(target).encode())
            stream.wait_opened()
        except ConnectionError as e:
            log.warning("%s: %s", target, e)
            socks.reply(sock, e.code if isinstance(e, StreamError) and e.code else socks.FAILED)
            _hang_up(sock)
            return
        try:
            _reset_on_close(sock, True)
            socks.reply(sock, socks.SUCCEEDED)
            # If it has given up before, that broke the connection. Else we would take its end
            # for that of a request. It may end what it sends early, though.
            sock.getpeername()
        except OSError as e:
            stream.reset(_why(e))
            return
    try:
        _relay(sock, stream)
    except (StreamError, OSError) as e:
        # Programs may well drop connections, but should learn why they get none.
        log.log(logging.DEBUG if stream.opened else logging.WARNING, "%s: %s", target, _why(e))


# -- for the peer --------------------------------------------------------------
def _serve_peer(mux: Mux, allowed: AllowList) -> None:
    slots = threading.BoundedSemaphore(MAX_STREAMS)

    def serve_stream(stream: Stream, target: Target) -> None:
        try:
            _serve_stream(stream, target)
        finally:
            slots.release()

    while (stream := mux.accept()) is not None:
        try:
            target = Target.parse(stream.target.decode("utf-8"))
        except ValueError:
            log.warning("refused an invalid target")
            stream.reset("invalid target", socks.FAILED)
            continue
        if not allowed.permits(target):
            log.warning("refused %s: not allowed", target)
            stream.reset("not allowed by the other side", socks.NOT_ALLOWED)
            continue
        # The peer can drop a stream and open another before we have noticed. (Short waits,
        # as on Windows nothing interrupts a long one.)
        while not (free := slots.acquire(timeout=0.25)) and not stream.failed:
            pass
        if not free:
            continue
        try:
            _start(serve_stream, stream, target)
        except RuntimeError as e:  # too many threads
            log.warning("failed to open %s: %s", target, e)
            stream.reset(str(e), socks.FAILED)
            slots.release()


def _serve_stream(stream: Stream, target: Target) -> None:
    try:
        sock = _connect(target, CONNECT_TIMEOUT)
    except (OSError, ValueError) as e:  # ValueError: not a possible host name
        log.warning("failed to open %s: %s", target, _why(e))
        stream.reset(_why(e), _code(e))
        return
    log.info("opened %s", target)
    with sock:
        try:
            stream.confirm()  # raises if the program has broken off meanwhile
            _relay(sock, stream)
        except (RuntimeError, OSError) as e:
            stream.reset(_why(e))
            log.debug("%s: %s", target, _why(e))


def _connect(target: Target, timeout: float) -> socket.socket:
    """Like `socket.create_connection`, but the connection is reset if it is closed too early,
    from the very start: this process may be killed as soon as there is one."""
    error = OSError("no address found")
    for family, kind, proto, _, address in socket.getaddrinfo(*target, type=socket.SOCK_STREAM):
        try:
            sock = socket.socket(family, kind, proto)  # fails for IPv6 if we don't have it
            try:
                _reset_on_close(sock, True)  # not after connecting: see above
                sock.settimeout(timeout)
                sock.connect(address)
                return sock
            except OSError:
                sock.close()
                raise
        except OSError as e:
            error = e
    raise error


def _why(e: BaseException) -> str:
    return getattr(e, "strerror", None) or str(e) or type(e).__name__


def _code(e: Exception) -> int:
    """The SOCKS reply for a failure to connect."""
    if isinstance(e, ConnectionRefusedError):
        return socks.REFUSED
    if isinstance(e, (TimeoutError, socket.gaierror, ValueError)):
        return socks.HOST_UNREACHABLE
    return {errno.ENETUNREACH: socks.NETWORK_UNREACHABLE,
            errno.EHOSTUNREACH: socks.HOST_UNREACHABLE}.get(
                getattr(e, "errno", None) or 0, socks.FAILED)


# -- between the two -----------------------------------------------------------
def _relay(sock: socket.socket, stream: Stream) -> None:
    """Pass on data both ways until both have ended. Raises if either end fails; closing
    ``sock`` then resets its connection, so that nobody mistakes a part for the whole."""
    sending = threading.Lock()
    broken = False  # sending has failed

    def send(data: memoryview) -> int:
        nonlocal broken
        with sending:
            try:
                return sock.send(data)
            except OSError as e:
                broken = not _is_ours(e)
                raise

    def upload() -> None:
        try:
            while data := _when_ready(stream, sock.recv, CHUNK):
                stream.send(data)
            # A reset is only reported once. If the other thread got it, this one sees what
            # looks like a proper end, but then the socket isn't connected any more. That
            # alone doesn't tell, as a reset can also follow a proper end.
            try:
                sock.getpeername()
            except OSError:
                with sending:  # if that thread is just getting it, wait until it knows
                    if broken:
                        raise
            if broken:
                raise ConnectionResetError("connection lost")
            stream.send_eof()
        except OSError as e:
            stream.reset(_why(e), patience=LAST_ANSWER_TIMEOUT)  # it may be a complete answer
        except StreamError:
            pass  # the other thread sees it too

    up = threading.Thread(target=upload, name="clipstream-forward", daemon=True)
    try:
        _reset_on_close(sock, True)  # also if this process dies
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.settimeout(CHECK)
        up.start()
        while data := stream.recv(CHUNK):
            left = memoryview(data)
            while left:
                left = left[_when_ready(stream, send, left, LAST_ANSWER_TIMEOUT):]
        sock.shutdown(socket.SHUT_WR)
        stream.wait_ended()
    except Exception as e:
        if isinstance(e, OSError) and up.ident is not None:
            # A service may answer and close before it has got everything, for example if a
            # request is too large. Give the other thread time to pass on that answer.
            start = time.monotonic()
            while (up.is_alive() and time.monotonic() - max(start, stream.last_progress)
                    < LAST_ANSWER_TIMEOUT):
                up.join(0.05)
        elif not isinstance(e, _Stalled):
            _wait_until_taken(sock)
        stream.reset(_why(e), patience=None if up.is_alive() else LAST_ANSWER_TIMEOUT)
        with contextlib.suppress(OSError):
            sock.shutdown(socket.SHUT_RD)  # wakes the other thread, on most platforms
        if up.ident is not None:
            up.join()
        raise
    up.join()
    _reset_on_close(sock, False)


class _Stalled(StreamError):
    """The stream has failed, and the socket hasn't been ready for a while."""


def _when_ready(stream: Stream, operation: Callable[[A], R], arg: A,
                patience: float = 0.0) -> R:
    """Do a socket operation that may block for long. Nothing interrupts one on every
    platform, so look every now and then whether ``stream`` has failed, and then give up
    after ``patience``."""
    give_up = None
    while True:
        try:
            return operation(arg)
        except TimeoutError as e:
            if not _is_ours(e):
                raise
            if stream.failed:
                now = time.monotonic()
                give_up = now + patience if give_up is None else give_up
                if now >= give_up:
                    raise _Stalled("the other side is gone") from None


def _wait_until_taken(sock: socket.socket) -> None:
    """Wait until the system at the other end has all that we sent. A reset drops the rest,
    and that end only takes so much before its program reads it. Not for ever, if it doesn't."""
    least, give_up = None, 0.0
    with contextlib.suppress(OSError):
        while left := _not_taken(sock):
            sock.getpeername()  # fails if the connection is broken already
            now = time.monotonic()
            if least is None or left < least:
                least, give_up = left, now + LAST_ANSWER_TIMEOUT
            elif now >= give_up:
                break
            time.sleep(0.01)


def _not_taken(sock: socket.socket) -> int:
    """How many bytes the other end hasn't acknowledged, or 0 if we can't tell. (On Windows
    waiting wouldn't help, as a reset there drops what the program hasn't read.)"""
    if sys.platform == "linux":
        import fcntl
        import termios
        unsent: int = struct.unpack("i", fcntl.ioctl(sock, termios.TIOCOUTQ, bytes(4)))[0]
        return unsent
    if sys.platform == "darwin":
        return sock.getsockopt(socket.SOL_SOCKET, SO_NWRITE)
    return 0


def _is_ours(e: OSError) -> bool:
    """Whether this is our own timeout, and not that of the connection."""
    return isinstance(e, TimeoutError) and e.errno is None


def _reset_on_close(sock: socket.socket, on: bool) -> None:
    if sys.platform == "darwin" and on:
        # Else this can't be turned off once both directions have ended.
        sock.setsockopt(socket.SOL_SOCKET, SO_NP_EXTENSIONS,
                        struct.pack("II", SONPX_SETOPTSHUT, SONPX_SETOPTSHUT))
    kind = "hh" if sys.platform == "win32" else "ii"
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack(kind, on, 0))


def _hang_up(sock: socket.socket) -> None:
    """Close normally, after a refusal. If we left anything unread, that would be a reset,
    which could overtake our answer."""
    give_up = time.monotonic() + HANG_UP_TIMEOUT
    with contextlib.suppress(OSError):
        sock.shutdown(socket.SHUT_WR)
        while (left := give_up - time.monotonic()) > 0:
            sock.settimeout(left)
            if not sock.recv(CHUNK):
                break
