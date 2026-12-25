"""Command-line interface: files, folders and pipes over the clipboard."""

from __future__ import annotations

import argparse
import contextlib
import getpass
import logging
import os
import signal
import socket
import stat
import sys
import tarfile
import time
import warnings

from . import bootstrap
from .clipboard import Backend, ClipboardTransport, FAST_POLL, get_backend
from .console import ConsoleHandler
from .pipe import pipe
from .stream import Connection, ConnectionTimeout, MAX_MTU, REWRITE_PAUSE
from .transfer import (
    RateMeter, check_extraction_support, recv_path, send_path,
)
from .transport import TransportBusy

log = logging.getLogger("clipstream")

CONNECT_TIMEOUT = 30.0
BUSY_TIMEOUT = 2.0  # for `bootstrap` to get hold of the clipboard
STOP_SIGNALS = [getattr(signal, name) for name in ("SIGTERM", "SIGHUP")
                if hasattr(signal, name)]  # no SIGHUP on Windows


def _password(args) -> bytes | None:
    if args.password is not None:
        return args.password.encode("utf-8")
    if args.ask_password and args.cmd == "pipe":
        # Without a terminal, getpass would warn and take it from the data.
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            try:
                return getpass.getpass("Shared password: ").encode("utf-8")
            except getpass.GetPassWarning:
                raise RuntimeError("no terminal to ask for the password; "
                                   "set CLIPSTREAM_PASSWORD instead") from None
    if args.ask_password:
        return getpass.getpass("Shared password: ").encode("utf-8")
    env = os.environ.get("CLIPSTREAM_PASSWORD")
    return env.encode("utf-8") if env else None


def _make_conn(args, backend: Backend, active: bool) -> Connection:
    return Connection(
        ClipboardTransport(backend),
        active=active,
        password=_password(args),
        mtu=args.mtu * 1024,
        compress=not args.no_compress,
        poll=args.poll or backend.poll,
        idle_timeout=args.idle_timeout,
        rewrite_pause=args.rewrite_pause,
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


def _not_negative(text: str) -> float:
    return 0.0 if float(text) == 0 else _positive(text)


def _add_common(p):
    p.add_argument("--mtu", type=_mtu, default=256,
                   help="max data per clipboard write in KiB, after compression; "
                        "the clipboard text is a third larger (default 256)")
    p.add_argument("--poll", type=_positive, metavar="S",
                   help="clipboard poll interval in seconds (default "
                        f"{FAST_POLL:g} on Windows and macOS, else {Backend.poll:g})")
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
    sub = ap.add_subparsers(dest="cmd", required=True)

    ps = sub.add_parser("send", help="send a file or folder")
    ps.add_argument("path", help="file or directory to send")
    _add_common(ps)

    pr = sub.add_parser("recv", help="receive a file or folder")
    pr.add_argument("--dest", default=".", help="destination directory")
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


def main(argv=None, pasted=False):
    """``pasted``: this is the script that `bootstrap` makes, which can also `install`."""
    args = _parser(pasted).parse_args(argv)
    _show_messages(args.debug)
    if args.cmd in ("bootstrap", "install"):
        return _make_copy(args)

    sending, piping = args.cmd == "send", args.cmd == "pipe"
    if piping:
        active = not args.listen
    else:
        active = args.role == "active" if args.role else sending
    conn = None
    skipped: list[str] = []
    try:
        _tell_the_peer_when_stopped()
        # Fail on local problems before involving the peer.
        if sending:
            os.stat(args.path)
        elif piping:
            if sys.stdin is None or sys.stdout is None:
                raise RuntimeError("standard input and output must be open")
        else:
            check_extraction_support()
        backend = get_backend()
        conn = _make_conn(args, backend, active=active)
        log.info("backend=%s role=%s, waiting for peer...", backend.name,
                 "active" if active else "passive")
        if piping:
            if args.listen:
                _wait_for_peer(conn)
            else:
                conn.connect(CONNECT_TIMEOUT)
            log.info("connected")
            _pipe_stdio(conn)
        else:
            conn.connect(CONNECT_TIMEOUT)
            log.info("connected; %s", "sending" if sending else "receiving")
            meter = RateMeter("sent" if sending else "recv")
            if sending:
                n = send_path(conn, args.path, progress=meter)
            else:
                n = recv_path(conn, args.dest, progress=meter, on_skip=skipped.append)
            meter.done(n)
        conn.shutdown()
    except KeyboardInterrupt:
        _ignore_signals()
        log.error("interrupted")
        _abort(conn, "interrupted")
        return 130
    except (RuntimeError, OSError, tarfile.TarError) as e:
        _ignore_signals()
        log.error("error: %s", e)
        _abort(conn, str(e))
        return 1
    if skipped:
        log.warning("warning: %d unsafe entries were NOT extracted:", len(skipped))
        for why in skipped:
            log.warning("  %s", why)
        return 1
    return 0


def _make_copy(args) -> int:
    """The commands that need no peer."""
    try:
        if args.cmd == "install":
            _tell_the_peer_when_stopped()  # here: clean up when stopped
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
            text = bootstrap.script()
            _to_clipboard(get_backend(), text)
            log.info("copied %d KB of text; on the other machine, paste it into a new file, "
                     "such as clip.py, and run: python clip.py --help", len(text) // 1000)
    except KeyboardInterrupt:
        log.error("interrupted")
        return 130
    except (RuntimeError, OSError) as e:
        log.error("error: %s", e)
        return 1
    return 0


def _to_clipboard(backend: Backend, text: str):
    give_up = time.monotonic() + BUSY_TIMEOUT
    while True:
        try:
            return backend.write(text)
        except TransportBusy:
            if time.monotonic() > give_up:
                raise
            time.sleep(0.05)


def _show_messages(debug: bool):
    handler = ConsoleHandler()
    when = " %(asctime)s.%(msecs)03d" if debug else ""
    handler.setFormatter(logging.Formatter(f"[clipstream{when}] %(message)s", "%H:%M:%S"))
    log.handlers = [handler]
    log.setLevel(logging.DEBUG if debug else logging.INFO)


def _wait_for_peer(conn: Connection):
    """Wait as long as it takes, but say so if there seems to be a problem."""
    said = "handshake timed out"  # nobody there yet, as expected
    while True:
        try:
            return conn.connect(CONNECT_TIMEOUT)
        except ConnectionTimeout as e:
            if str(e) != said:
                said = str(e)
                log.warning("still waiting: %s", said)


def _pipe_stdio(conn: Connection):
    source = open(sys.stdin.fileno(), "rb", buffering=0, closefd=False)
    pipe(conn, source, _Stdout(), until_peer_ends=source.isatty())


class _Stdout:
    """Standard output that can be ended while we go on running.

    Unbuffered: bytes are passed on as they come, and after an error there is
    nothing left to flush when we exit."""

    def __init__(self):
        self._file = open(os.dup(sys.stdout.fileno()), "wb", buffering=0)
        self.write = self._file.write
        with open(os.devnull, "wb") as null:  # leave no other copy open
            os.dup2(null.fileno(), sys.stdout.fileno())

    def close(self):
        fd = self._file.fileno()
        if stat.S_ISSOCK(os.fstat(fd).st_mode):
            # Under socat or inetd it is stdin too, so closing it is not enough.
            with (socket.socket(fileno=os.dup(fd)) as s, contextlib.suppress(OSError)):
                s.shutdown(socket.SHUT_WR)
        self._file.close()


def _tell_the_peer_when_stopped():
    """Treat `STOP_SIGNALS` like Ctrl+C, so that the peer hears of it and no temporary
    file stays behind: ssh hangs up on its ProxyCommand. Those set to be ignored, as by
    nohup, still are."""
    def stop(*_):
        _ignore_signals()
        raise KeyboardInterrupt

    for sig in (signal.SIGINT, *STOP_SIGNALS):
        if signal.getsignal(sig) in (signal.SIG_DFL, signal.default_int_handler):
            signal.signal(sig, stop)


def _ignore_signals():
    """Let us finish telling the peer, which takes a few seconds at most: a closed
    terminal sends more than one signal. (Not SIG_IGN, as clipboard helpers we
    start would inherit that.)"""
    for sig in (signal.SIGINT, *STOP_SIGNALS):
        signal.signal(sig, lambda *_: None)


def _abort(conn: Connection | None, reason: str):
    # Also replaces an unanswered SYN, so it can't confuse a later receiver.
    if conn is not None:
        conn.abort(reason)


if __name__ == "__main__":
    sys.exit(main())
