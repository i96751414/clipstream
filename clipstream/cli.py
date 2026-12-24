"""Command-line interface: files, folders and pipes over the clipboard."""

from __future__ import annotations

import argparse
import contextlib
import getpass
import os
import signal
import socket
import stat
import sys
import tarfile
import warnings

from .clipboard import Backend, ClipboardTransport, get_backend
from .pipe import pipe
from .stream import Connection, ConnectionTimeout, MAX_MTU
from .transfer import (
    RateMeter, check_extraction_support, recv_path, send_path,
)

CONNECT_TIMEOUT = 30.0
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
        poll=args.poll,
        idle_timeout=args.idle_timeout,
        debug=args.debug,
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


def _add_common(p):
    p.add_argument("--mtu", type=_mtu, default=256,
                   help="max data per clipboard write in KiB, after compression; "
                        "the clipboard text is a third larger (default 256)")
    p.add_argument("--poll", type=_positive, default=0.03,
                   help="clipboard poll interval in seconds (default 0.03)")
    p.add_argument("--idle-timeout", type=_positive, default=60.0, metavar="S",
                   help="give up when the peer is silent this long (default 60)")
    p.add_argument("--no-compress", action="store_true",
                   help="disable zlib compression of segments")
    p.add_argument("--password", metavar="PW",
                   help="encrypt with this password (or set CLIPSTREAM_PASSWORD)")
    p.add_argument("--ask-password", action="store_true",
                   help="prompt for the encryption password")
    p.add_argument("--debug", action="store_true", help="verbose frame logging")


def main(argv=None):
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

    args = ap.parse_args(argv)

    sending, piping = args.cmd == "send", args.cmd == "pipe"
    if piping:
        active = not args.listen
    else:
        active = args.role == "active" if args.role else sending
    conn = None
    skipped: list[str] = []
    try:
        _tell_the_peer_when_stopped(STOP_SIGNALS if piping else [])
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
        _say(f"[clipstream] backend={backend.name} "
             f"role={'active' if active else 'passive'}, waiting for peer...")
        if piping:
            if args.listen:
                _wait_for_peer(conn)
            else:
                conn.connect(CONNECT_TIMEOUT)
            _say("[clipstream] connected")
            _pipe_stdio(conn)
        else:
            conn.connect(CONNECT_TIMEOUT)
            _say(f"[clipstream] connected; {'sending' if sending else 'receiving'}")
            meter = RateMeter("sent" if sending else "recv")
            if sending:
                n = send_path(conn, args.path, progress=meter)
            else:
                n = recv_path(conn, args.dest, progress=meter, on_skip=skipped.append)
            meter.done(n)
        conn.shutdown()
    except KeyboardInterrupt:
        _ignore_signals()
        _say("\n[clipstream] interrupted")
        _abort(conn, "interrupted")
        return 130
    except (RuntimeError, OSError, tarfile.TarError) as e:
        _ignore_signals()
        _say(f"\n[clipstream] error: {e}")
        _abort(conn, str(e))
        return 1
    if skipped:
        _say(f"[clipstream] warning: {len(skipped)} unsafe entries were NOT extracted:")
        for why in skipped:
            _say(f"  {why}")
        return 1
    return 0


def _say(text: str):
    """A message for the user. If nobody can see it we go on: the peer may still
    have to be told something."""
    if sys.stderr is not None:  # else print uses stdout, which may carry data
        try:
            print(text, file=sys.stderr)
        except OSError:
            sys.stderr = None  # or flushing it at exit would change our status


def _wait_for_peer(conn: Connection):
    """Wait as long as it takes, but say so if there seems to be a problem."""
    said = "handshake timed out"  # nobody there yet, as expected
    while True:
        try:
            return conn.connect(CONNECT_TIMEOUT)
        except ConnectionTimeout as e:
            if str(e) != said:
                said = str(e)
                _say(f"[clipstream] still waiting: {said}")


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


def _tell_the_peer_when_stopped(signals: list):
    """Treat ``signals`` like Ctrl+C, so that the peer hears of it: ssh hangs up on
    its ProxyCommand. Those set to be ignored, as by nohup, still are."""
    def stop(*_):
        _ignore_signals()
        raise KeyboardInterrupt

    for sig in (signal.SIGINT, *signals):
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
