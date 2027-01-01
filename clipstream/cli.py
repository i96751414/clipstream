"""Command-line interface: files, folders, pipes and ports over the clipboard."""

from __future__ import annotations

import argparse
import contextlib
import getpass
import logging
import os
import queue
import signal
import socket
import stat
import sys
import tarfile
import threading
import time
import warnings
from collections.abc import Callable, Sequence
from typing import Never, TypeVar

from . import __version__, bootstrap
from .clipboard import Backend, FAST_POLL, get_backend
from .console import ConsoleHandler
from .forward import AllowList, Door, Target, forward
from .pipe import pipe
from .stream import Connection, ConnectionTimeout, MAX_MAX_POLL, MAX_MTU, REWRITE_PAUSE
from .transfer import (
    RateMeter, SkipList, check_destination, check_extraction_support,
    extraction_has_known_holes, recv_path, send_path,
)
from .transport import TransportBusy, TransportError
from .via import ViaTransport, parse as parse_address

log = logging.getLogger("clipstream")

T = TypeVar("T")

CONNECT_TIMEOUT = 30.0
SIGNAL_PAUSE = 0.25  # seconds; before Python 3.14, Windows may tell us of Ctrl+C only after it
BUSY_TIMEOUT = 2.0  # for `bootstrap` to get hold of the clipboard
EXPECTED = (RuntimeError, OSError, tarfile.TarError)  # errors: anything else is a bug
CLEAN_UP_TIMEOUT = 5.0  # to remove what has been received in part
CHUNK = 64 * 1024  # to write to stdout at once
MAX_FILES = 4096
# What the other side has to run
COUNTERPARTS = {"send": "recv", "recv": "send", "pipe": "pipe", "forward": "forward"}
KEEP_COPY = 600              # seconds; `forward` may be idle all day
STOP_SIGNALS = [getattr(signal, name) for name in ("SIGTERM", "SIGHUP")
                if hasattr(signal, name)]  # no SIGHUP on Windows


def _password(args: argparse.Namespace) -> bytes | None:
    password: str | None = args.password
    if password is None:
        password = (_ask_password(args) if args.ask_password
                    else os.environ.get("CLIPSTREAM_PASSWORD") or None)
    # The bytes that were given, also if they aren't UTF-8
    return None if password is None else password.encode("utf-8", "surrogateescape")


def _ask_password(args: argparse.Namespace) -> str:
    with warnings.catch_warnings():
        if args.cmd == "pipe" or sys.stdin is None:
            # Without a terminal, getpass would warn and take it from the data, or crash.
            warnings.simplefilter("error", getpass.GetPassWarning)
        try:
            return getpass.getpass("Shared password: ")
        except getpass.GetPassWarning:
            raise RuntimeError("no terminal to ask for the password; "
                               "set CLIPSTREAM_PASSWORD instead") from None
        except EOFError:  # Ctrl+D, or no input at all
            raise RuntimeError("no password given") from None


def _has_password(args: argparse.Namespace) -> bool:
    if args.password is not None:
        return bool(args.password != "")
    return bool(args.ask_password or os.environ.get("CLIPSTREAM_PASSWORD"))


def _open_slot(args: argparse.Namespace) -> Backend | ViaTransport:
    """What we share with the other side: the clipboard, unless told otherwise."""
    source = args.via or args.via_in
    return ViaTransport(source, args.via_out, args.via_token) if source else get_backend()


def _make_conn(args: argparse.Namespace, backend: Backend | ViaTransport,
               active: bool) -> Connection:
    return Connection(
        backend,
        active=active,
        password=_password(args),
        mtu=args.mtu and args.mtu * 1024,
        max_mtu=args.max_mtu and args.max_mtu * 1024,
        compress=not args.no_compress,
        poll=args.poll or backend.poll,
        max_poll=args.max_poll,
        idle_timeout=args.idle_timeout,
        rewrite_pause=args.rewrite_pause,
        service=args.cmd,
        expects=COUNTERPARTS[args.cmd],
        keep_copy=args.keep_copy if args.cmd == "forward" else 0,
    )


def _mtu(text: str) -> int:
    n = int(text)
    if not 1 <= n <= MAX_MTU // 1024:
        raise argparse.ArgumentTypeError(f"must be 1..{MAX_MTU // 1024}")
    return n


def _positive(text: str) -> float:
    x = float(text)
    if not 0 < x < float("inf"):
        raise argparse.ArgumentTypeError("must be positive")
    return x


def _max_poll(text: str) -> float:
    x = _positive(text)
    if x > MAX_MAX_POLL:
        raise argparse.ArgumentTypeError(f"must be at most {MAX_MAX_POLL:g}")
    return x


def _not_negative(text: str) -> float:
    return 0.0 if float(text) == 0 else _positive(text)


def _keep_copy(text: str) -> float | None:
    return None if text == "none" else _not_negative(text)


def _local_port(text: str) -> tuple[int, Target]:
    port, _, target = text.partition(":")
    return _port(port), _checked(Target.parse, target)


def _port(text: str) -> int:
    try:
        return Target.parse(f"localhost:{text}").port
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a port") from None


def _pattern(text: str) -> str:
    _checked(lambda t: AllowList([t]), text)
    return text


def _checked(parse: Callable[[str], T], text: str) -> T:
    try:
        return parse(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def _address(text: str) -> str:
    _checked(parse_address, text)
    return text


def _add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--via", type=_address, metavar="KIND:...",
                   help="use this instead of the clipboard, also on the other side: "
                        "file:PATH for a file that both can read and write")
    p.add_argument("--via-in", type=_address, metavar="KIND:...",
                   help="read from here what the other side writes: file:PATH, or cmd:COMMAND "
                        "for one that prints it. Needs --via-out")
    p.add_argument("--via-out", type=_address, metavar="KIND:...",
                   help="write here: file:PATH, or cmd:COMMAND for one that gets the text on "
                        "its standard input. Needs --via-in")
    p.add_argument("--via-token", type=_address, metavar="KIND:...",
                   help="if --via-in is a command: cmd:COMMAND for one that prints something "
                        "short, and something else after each write. Then the text is only "
                        "read if it has changed")
    p.add_argument("--mtu", type=_mtu, metavar="KIB",
                   help="max data per clipboard write in KiB, after compression; "
                        "the clipboard text is a third larger. Less is used if the link doesn't "
                        "take that (default 256)")
    p.add_argument("--max-mtu", type=_mtu, metavar="KIB",
                   help="in a long transfer, also try more per write than --mtu, up to this, and "
                        "keep to it if it is faster (default 4096, but with --mtu: never more "
                        "than that)")
    p.add_argument("--poll", type=_positive, metavar="S",
                   help="clipboard poll interval in seconds (default "
                        f"{FAST_POLL:g} on Windows, macOS, most of Wayland and for files, else "
                        f"{Backend.poll:g})")
    p.add_argument("--max-poll", type=_max_poll, metavar="S",
                   help="while nothing is sent or received, look less and less often, up to "
                        "this many seconds apart, for instance to start fewer clipboard "
                        "helpers. The next thing the other side sends may be noticed that much "
                        f"later. At most {MAX_MAX_POLL:g} (default: always --poll)")
    p.add_argument("--idle-timeout", type=_positive, default=60.0, metavar="S",
                   help="give up when the peer is silent this long (default 60)")
    p.add_argument("--rewrite-pause", type=_not_negative, default=REWRITE_PAUSE, metavar="S",
                   help="if other programs keep replacing our data on the clipboard and "
                        "the peer is silent, wait up to this many seconds before "
                        f"putting it back (default {REWRITE_PAUSE:g})")
    p.add_argument("--no-compress", action="store_true",
                   help="disable zlib compression of segments")
    p.add_argument("--password", metavar="PW",
                   help="encrypt with this password (or set CLIPSTREAM_PASSWORD)")
    p.add_argument("--ask-password", action="store_true",
                   help="prompt for the encryption password")
    p.add_argument("--debug", action="store_true",
                   help="log every frame, and the time of each message")


def _parser(pasted: bool = False) -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="clipstream",
        description="Transfer files/folders, or connect programs, over a shared clipboard "
                    "(RDP, VNC, VM, KVM switch).")
    ap.add_argument("--version", action="version", version=f"clipstream {__version__}")
    sub = ap.add_subparsers(dest="cmd", required=True)

    ps = sub.add_parser("send", help="send a file or folder")
    ps.add_argument("path", help="file or directory to send")
    _add_common(ps)

    pr = sub.add_parser("recv", help="receive a file or folder")
    pr.add_argument("--dest", default=".", help="destination directory")
    pr.add_argument("--no-folder-limit", action="store_true",
                    help="allow any number of folders, though all are kept in memory until "
                         "the end (default: about 400,000)")
    _add_common(pr)

    for p in (ps, pr):
        p.add_argument("--role", choices=["active", "passive"],
                       help="override who opens the connection (default: "
                            "sender=active, receiver=passive)")

    pp = sub.add_parser("pipe", help="connect stdin and stdout to the other side's")
    pp.add_argument("--listen", action="store_true",
                    help="wait for the other side, which must run without this "
                         "option; start this side first")
    _add_common(pp)

    pf = sub.add_parser("forward", help="let programs on one side connect to services that "
                                        "the other side can reach")
    pf.add_argument("--listen", action="store_true",
                    help="wait for the other side, which must run without this "
                         "option; start this side first")
    pf.add_argument("-L", dest="ports", action="append", type=_local_port, default=[],
                    metavar="PORT:HOST:PORT",
                    help="pass connections to this port of this machine on to that host and "
                         "port, as seen from the other side, which has to allow it")
    pf.add_argument("-D", dest="proxies", action="append", type=_port, default=[],
                    metavar="PORT",
                    help="run a SOCKS5 proxy on this port of this machine, to reach whatever "
                         "the other side allows")
    pf.add_argument("--allow", action="append", type=_pattern, default=[],
                    metavar="HOST:PORT",
                    help="let the other side connect to this target; '*' can stand for the "
                         "port, the host, or the first part of its name: '*.example.com:443'")
    pf.add_argument("--allow-all", action="store_true",
                    help="let the other side connect to anything this machine can reach")
    pf.add_argument("--keep-copy", type=_keep_copy, default=KEEP_COPY, metavar="S",
                    help="leave what you copy on the clipboard for this many seconds, unless "
                         "a program sends or receives something; then a lost connection is "
                         "noticed that much later. 0 = replace it at the next check, none = no "
                         f"limit. The shorter one of both sides counts (default {KEEP_COPY})")
    _add_common(pf)

    pb = sub.add_parser("bootstrap", help="copy clipstream itself, as a script to "
                                          "paste on the other machine")
    pb.add_argument("--print", action="store_true",
                    help="write the script to stdout, and leave the clipboard alone")
    pb.set_defaults(debug=False)

    if pasted:
        pi = sub.add_parser("install", help="write clipstream itself to a new folder, to run "
                                            "as `python FOLDER`")
        pi.add_argument("folder", help="the folder to make; must not exist yet")
        pi.set_defaults(debug=False)
    return ap


def _misfits(args: argparse.Namespace) -> str:
    """What is wrong with options that are fine by themselves."""
    if args.cmd in ("bootstrap", "install"):
        return ""
    if args.cmd == "forward":
        if not (args.ports or args.proxies or args.allow or args.allow_all):
            return "forward needs -L, -D, --allow or --allow-all"
        ports = [port for port, _ in args.ports] + args.proxies
        if len(set(ports)) < len(ports):
            return "each -L and -D needs a port of its own"
    if args.via and (args.via_in or args.via_out):
        return "use either --via, or --via-in and --via-out"
    if args.mtu and args.max_mtu and args.max_mtu < args.mtu:
        return "--max-mtu can't be less than --mtu"
    if bool(args.via_in) != bool(args.via_out):
        return "--via-in and --via-out need each other"
    if (args.via or "").startswith("cmd:"):
        return "reading and writing need different commands: use --via-in and --via-out"
    if args.via_token and not ((args.via_in or "").startswith("cmd:")
                               and args.via_token.startswith("cmd:")):
        return "--via-token has to be a command, and is only for a command as --via-in"
    return ""


def main(argv: Sequence[str] | None = None, pasted: bool = False) -> int:
    """``pasted``: this is the script that `bootstrap` makes, which can also `install`."""
    parser = _parser(pasted)
    args = parser.parse_args(argv)
    if wrong := _misfits(args):
        parser.error(wrong)
    _show_messages(args.debug)
    if args.cmd in ("bootstrap", "install"):
        return _make_copy(args)

    sending, piping = args.cmd == "send", args.cmd == "pipe"
    forwarding = args.cmd == "forward"
    if piping or forwarding:
        active = not args.listen
    else:
        active = args.role == "active" if args.role else sending
    conn = backend = None
    skipped = SkipList()
    doors: list[Door] = []
    allowed = AllowList()
    work = _Work()
    try:
        _raise_when_stopped()
        # Fail on local problems before involving the peer.
        if sending:
            os.stat(args.path)
        elif piping:
            if sys.stdin is None or sys.stdout is None:
                raise RuntimeError("standard input and output must be open")
        elif forwarding:
            _allow_many_files()
            doors += [Door(port, target) for port, target in args.ports]
            doors += [Door(port) for port in args.proxies]
            allowed = AllowList(args.allow, args.allow_all)
            if allowed.everything and not _has_password(args):
                log.warning("warning: without a password, any program that can use %s "
                            "can connect to everything this machine can reach, "
                            "including services that only listen on localhost",
                            "what you share" if args.via or args.via_in
                            else "the shared clipboard")
        else:
            check_extraction_support()
            check_destination(args.dest)
            if extraction_has_known_holes() and not _has_password(args):
                log.warning("warning: this Python has known security holes in how it extracts "
                            "archives: a malicious sender could write files outside the "
                            "destination. Update it (fixed in 3.11.13, 3.12.11 and 3.13.4), or "
                            "only receive from a sender you trust, with a password")
        backend = _open_slot(args)
        conn = _make_conn(args, backend, active=active)
        log.info("backend=%s role=%s, waiting for peer...", backend.name,
                 "active" if active else "passive")
        work.run(lambda: _serve(args, conn, doors, allowed, skipped, work))
    except KeyboardInterrupt:
        _ignore_signals()
        _abort(conn, "interrupted")  # first, as nobody may read our messages
        log.error("interrupted")
        if args.cmd == "recv":  # nothing else leaves anything, and some of it may hang
            work.wait(CLEAN_UP_TIMEOUT)
        return 130
    except EXPECTED as e:
        _ignore_signals()
        _abort(conn, str(e))
        log.error("error: %s", e)
        work.wait(CLEAN_UP_TIMEOUT)
        return 1
    finally:
        _close(backend)
    if left_out := skipped.lines():
        log.warning("warning: unsafe entries were NOT extracted:")
        for why in left_out:
            log.warning("  %s", why)
        return 1
    return 0


def _serve(args: argparse.Namespace, conn: Connection, doors: list[Door], allowed: AllowList,
           skipped: SkipList, work: _Work) -> None:
    """The commands that need a peer, from connecting to it until both are done."""
    def progress(n: int) -> None:
        work.check()
        meter(n)

    if args.cmd in ("pipe", "forward"):
        if args.listen:
            _wait_for_peer(conn)
        else:
            conn.connect(CONNECT_TIMEOUT)
        log.info("connected")
        if args.cmd == "pipe":
            _pipe_stdio(conn, work)
        else:
            forward(conn, doors, allowed, on_ready=lambda: _show_doors(doors))
    else:
        sending = args.cmd == "send"
        conn.connect(CONNECT_TIMEOUT)
        log.info("connected; %s", "sending" if sending else "receiving")
        meter = RateMeter("sent" if sending else "recv")
        if sending:
            n = send_path(conn, args.path, progress=progress, on_skip=skipped.add)
        else:
            n = recv_path(conn, args.dest, progress=progress, on_skip=skipped.add,
                          limit_folders=not args.no_folder_limit)
        work.check()
        meter.done(n)
    conn.shutdown()


def _make_copy(args: argparse.Namespace) -> int:
    """The commands that need no peer."""
    try:
        if args.cmd == "install":
            _raise_when_stopped()
            bootstrap.install(args.folder)
            log.info("installed; to use it, run: python \"%s\" --help", args.folder)
        elif args.print:
            if sys.stdout is None:
                raise RuntimeError("standard output must be open")
            try:
                sys.stdout.write(bootstrap.script())
                sys.stdout.flush()
            except OSError:
                sys.stdout = None  # or Python tries again when it exits, and complains
                raise
        else:
            text = bootstrap.script().encode("utf-8")
            with get_backend() as backend:
                _to_clipboard(backend, text)
            log.info("copied %d KB of text; on the other machine, paste it into a new file, "
                     "such as clip.py, and run: python clip.py --help", len(text) // 1000)
    except KeyboardInterrupt:
        log.error("interrupted")
        return 130
    except (RuntimeError, OSError) as e:
        log.error("error: %s", e)
        return 1
    return 0


def _to_clipboard(backend: Backend, text: bytes) -> None:
    give_up = time.monotonic() + BUSY_TIMEOUT
    while True:
        try:
            return backend.write(text)
        except TransportBusy:
            if time.monotonic() > give_up:
                raise
            time.sleep(0.05)


def _show_messages(debug: bool) -> None:
    handler = ConsoleHandler()
    when = " %(asctime)s.%(msecs)03d" if debug else ""
    handler.setFormatter(logging.Formatter(f"[clipstream{when}] %(message)s", "%H:%M:%S"))
    log.handlers = [handler]
    log.setLevel(logging.DEBUG if debug else logging.INFO)


def _wait_for_peer(conn: Connection) -> None:
    """Wait as long as it takes, but say so if there seems to be a problem."""
    said = "handshake timed out"  # nobody there yet, as expected
    while True:
        try:
            return conn.connect(CONNECT_TIMEOUT)
        except ConnectionTimeout as e:
            if str(e) != said:
                said = str(e)
                log.warning("still waiting: %s", said)


def _pipe_stdio(conn: Connection, work: _Work) -> None:
    source = _Stdin(work)
    pipe(conn, source, _Stdout(work), until_peer_ends=source.isatty())


def _allow_many_files() -> None:
    """Each connection needs one, and so do clipboard helpers. The usual limit is only 256
    on macOS; it can be raised without special rights."""
    if sys.platform != "win32":  # there is no such limit
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != resource.RLIM_INFINITY and soft < MAX_FILES:
            enough = MAX_FILES if hard == resource.RLIM_INFINITY else min(hard, MAX_FILES)
            with contextlib.suppress(OSError, ValueError):
                resource.setrlimit(resource.RLIMIT_NOFILE, (enough, hard))


def _show_doors(doors: list[Door]) -> None:
    for door in doors:
        log.info("listening on %s", door)
    log.info("ready; stop with Ctrl+C")


class _Stdin:
    """Standard input. Ctrl+C also ends the program that writes to it. The peer must not take that
    for the end of the data, nor hear only of an error that it causes."""

    def __init__(self, work: _Work) -> None:
        self._work = work
        self._file = open(sys.stdin.fileno(), "rb", buffering=0, closefd=False)
        self.isatty = self._file.isatty

    def read(self, size: int) -> bytes | None:
        try:
            data = self._file.read(size)
        except OSError:
            self._work.check_signals()
            raise
        if data == b"":
            self._work.check_signals()
        return data


class _Stdout:
    """Standard output that can be ended while we go on running.

    Unbuffered: bytes are passed on as they come, and after an error there is
    nothing left to flush when we exit."""

    def __init__(self, work: _Work) -> None:
        self._work = work
        self._file = open(os.dup(sys.stdout.fileno()), "wb", buffering=0)
        with open(os.devnull, "wb") as null:  # leave no other copy open
            os.dup2(null.fileno(), sys.stdout.fileno())

    def write(self, data: memoryview) -> int | None:
        self._work.check()
        try:
            return self._file.write(data[:CHUNK])
        except OSError:  # Ctrl+C may also have ended the program that reads this
            self._work.check_signals()
            raise

    def close(self) -> None:
        fd = self._file.fileno()
        if stat.S_ISSOCK(os.fstat(fd).st_mode):
            # Under socat or inetd it is stdin too, so closing it is not enough.
            with (socket.socket(fileno=os.dup(fd)) as s, contextlib.suppress(OSError)):
                s.shutdown(socket.SHUT_WR)
        self._file.close()


class _Work:
    """What we do with a connection, in a thread of its own.

    Python handles signals in the main thread, between any two of its steps. To raise an
    exception there isn't safe once we share locks with other threads: just after one has been
    taken, it would stay taken for good, and the peer never hear of us again. So here the main
    thread only waits, and a signal only tells it to stop doing that."""

    def __init__(self) -> None:
        # Why the main thread is to go on: an error, or None. Or what it is to set, and wait on.
        # Signal handlers may use this kind of queue.
        self._news: queue.SimpleQueue[BaseException | threading.Event | None] = (
            queue.SimpleQueue())
        self._thread: threading.Thread | None = None
        self._stopped = False

    def run(self, fn: Callable[[], None]) -> None:
        """Returns, or raises, as ``fn`` does. Raises `KeyboardInterrupt` if we are to stop: then
        abort the connection, for ``fn`` to fail, and `wait`. ``fn`` also has to `check` now and
        then."""
        _when_stopped(self._stop)
        thread = threading.Thread(target=self._run, args=(fn,), name="clipstream-work", daemon=True)
        thread.start()
        self._thread = thread
        while True:
            with contextlib.suppress(queue.Empty):
                news = self._news.get(timeout=SIGNAL_PAUSE)
                if not isinstance(news, threading.Event):
                    break
                news.set()
        if news is not None:
            raise news

    def _stop(self) -> None:
        self._news.put(KeyboardInterrupt())
        self._stopped = True  # only now, or `run` could get what `check` raises

    def check(self) -> None:
        """Raises if we are to stop. Without this, much more could be done with what has
        already arrived."""
        if self._stopped:
            raise RuntimeError("interrupted")

    def check_signals(self) -> None:
        """Like `check`, but also notices a signal that Python hasn't handled yet: it does so
        before the main thread can answer us."""
        if sys.platform == "win32":
            time.sleep(0.05)  # Ctrl+C gets a thread of its own there, which may be late
        answered = threading.Event()
        self._news.put(answered)
        while not answered.wait(SIGNAL_PAUSE):
            self.check()  # it no longer answers then
        self.check()

    def _run(self, fn: Callable[[], None]) -> None:
        error: Exception | None = RuntimeError("unexpected; see the details")
        try:
            fn()
            error = None
        except EXPECTED as e:
            error = e
        finally:  # Python shows any other exception, for which there must be time
            self._news.put(error)

    def wait(self, timeout: float) -> None:
        """Let it clean up."""
        if self._thread is not None:
            self._thread.join(timeout)


def _raise_when_stopped() -> None:
    """Treat `STOP_SIGNALS` like Ctrl+C, so that no temporary file stays behind."""
    def stop() -> Never:
        _ignore_signals()
        raise KeyboardInterrupt

    _when_stopped(stop)


def _when_stopped(do: Callable[[], None]) -> None:
    """Call ``do`` on Ctrl+C or one of `STOP_SIGNALS`, so that the peer hears of it: ssh hangs up
    on its ProxyCommand. Those set to be ignored, as by nohup, still are."""
    for sig in (signal.SIGINT, *STOP_SIGNALS):
        if signal.getsignal(sig) != signal.SIG_IGN:
            signal.signal(sig, lambda *_: do())


def _ignore_signals() -> None:
    """Let us finish telling the peer, which takes a few seconds at most: a closed
    terminal sends more than one signal. (Not SIG_IGN, as clipboard helpers we
    start would inherit that.)"""
    for sig in (signal.SIGINT, *STOP_SIGNALS):
        signal.signal(sig, lambda *_: None)


def _abort(conn: Connection | None, reason: str) -> None:
    # Also replaces an unanswered SYN, so it can't confuse a later receiver.
    if conn is not None:
        conn.abort(reason)


def _close(backend: Backend | ViaTransport | None) -> None:
    """Or a command that hangs could go on without us, and what we wrote last be gone."""
    if backend is not None:
        try:
            backend.close()
        except TransportError as e:
            log.warning("warning: %s", e)


if __name__ == "__main__":
    sys.exit(main())
