"""Command-line interface: send/receive files and folders over the clipboard."""

from __future__ import annotations

import argparse
import getpass
import os
import sys
import tarfile

from .clipboard import Backend, ClipboardTransport, get_backend
from .stream import Connection, MAX_MTU
from .transfer import (
    RateMeter, check_extraction_support, recv_path, send_path,
)


def _password(args) -> bytes | None:
    if args.password is not None:
        return args.password.encode("utf-8")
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
    p.add_argument("--role", choices=["active", "passive"],
                   help="override who opens the connection (default: "
                        "sender=active, receiver=passive)")
    p.add_argument("--debug", action="store_true", help="verbose frame logging")


def main(argv=None):
    ap = argparse.ArgumentParser(
        prog="clipstream",
        description="Transfer files/folders over a shared clipboard "
                    "(RDP, VNC, VM, KVM switch).")
    sub = ap.add_subparsers(dest="cmd", required=True)

    ps = sub.add_parser("send", help="send a file or folder")
    ps.add_argument("path", help="file or directory to send")
    _add_common(ps)

    pr = sub.add_parser("recv", help="receive a file or folder")
    pr.add_argument("--dest", default=".", help="destination directory")
    _add_common(pr)

    args = ap.parse_args(argv)

    sending = args.cmd == "send"
    active = args.role == "active" if args.role else sending
    conn = None
    skipped: list[str] = []
    try:
        # Fail on local problems before involving the peer.
        if sending:
            os.stat(args.path)
        else:
            check_extraction_support()
        backend = get_backend()
        conn = _make_conn(args, backend, active=active)
        print(f"[clipstream] backend={backend.name} "
              f"role={'active' if active else 'passive'} "
              f"— waiting for peer...", file=sys.stderr)
        conn.connect()
        print(f"[clipstream] connected; {'sending' if sending else 'receiving'}",
              file=sys.stderr)
        meter = RateMeter("sent" if sending else "recv")
        if sending:
            n = send_path(conn, args.path, progress=meter)
        else:
            n = recv_path(conn, args.dest, progress=meter, on_skip=skipped.append)
        meter.done(n)
        conn.shutdown()
    except KeyboardInterrupt:
        print("\n[clipstream] interrupted", file=sys.stderr)
        _abort(conn, "interrupted")
        return 130
    except (RuntimeError, OSError, tarfile.TarError) as e:
        print(f"\n[clipstream] error: {e}", file=sys.stderr)
        _abort(conn, str(e))
        return 1
    if skipped:
        print(f"[clipstream] warning: {len(skipped)} unsafe entries were NOT "
              f"extracted:", file=sys.stderr)
        for why in skipped:
            print(f"  {why}", file=sys.stderr)
        return 1
    return 0


def _abort(conn: Connection | None, reason: str):
    # Also replaces an unanswered SYN, so it can't confuse a later receiver.
    if conn is not None:
        conn.abort(reason)


if __name__ == "__main__":
    sys.exit(main())
