"""File and folder transfer on top of a :class:`Connection`.

The payload is a streamed tar archive, so a file or a whole directory tree is
sent uniformly without a temp copy: the archive is produced on the fly on the
sender and extracted on the fly on the receiver. Per-frame crc/HMAC already
guard integrity; extraction uses the tar 'data' filter to prevent path
traversal from a crafted archive.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import secrets
import shutil
import tarfile
import time
from collections.abc import Callable
from typing import Optional

from .stream import Connection, ConnectionError

log = logging.getLogger("clipstream")

ProgressCB = Optional[Callable[[int], None]]

MAX_REASON = 200             # characters for an entry that was left out
MAX_SHOWN = 3500             # bytes for all of them: the sender must get that in time
MAX_RESULT = 64 * 1024       # that we take from the receiver


class _ConnWriter:
    def __init__(self, conn: Connection, progress: ProgressCB = None):
        self.conn = conn
        self.n = 0
        self.progress = progress
        self.failed = False  # then drop the rest: see send_path()

    def write(self, data: bytes) -> int:
        if self.failed:
            return len(data)
        try:
            self.conn.send(bytes(data))
            self.n += len(data)
            if self.progress:
                self.progress(self.conn.bytes_acked)
        except BaseException:
            self.failed = True
            raise
        return len(data)


class _ConnReader:
    def __init__(self, conn: Connection, progress: ProgressCB = None):
        self.conn = conn
        self.n = 0
        self.progress = progress

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            chunks = []
            while True:
                c = self.conn.recv(65536)
                if not c:
                    break
                chunks.append(c)
            data = b"".join(chunks)
        else:
            data = self.conn.recv_exact(size)
        self.n += len(data)
        if self.progress:
            self.progress(self.n)
        return data


class _TarFile(tarfile.TarFile):
    """Files get their name once they are complete. Until then, one that was there
    before stays as it is, and a broken transfer leaves no partial one."""

    def makefile(self, tarinfo, targetpath):
        if os.path.islink(targetpath):
            targetpath = os.path.realpath(targetpath)  # keep the link, as open() would
        if os.path.isfile(targetpath) or os.path.isdir(targetpath):
            # If we may not or can't overwrite it, find out now, not after receiving
            # all of the file.
            os.close(os.open(targetpath, os.O_WRONLY))
        elif os.path.exists(targetpath):  # a device or a named pipe
            super().makefile(tarinfo, targetpath)
            return
        part = os.path.join(os.path.dirname(targetpath), f".{secrets.token_hex(4)}.part")
        try:
            # Private until it is complete and gets the mode of the original.
            os.close(os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
            super().makefile(tarinfo, part)
            try:
                os.replace(part, targetpath)
            except OSError:
                # Another program has it open (Windows), it is a mount point, ... It can
                # still be written to, and now that takes only a moment.
                shutil.copyfile(part, targetpath)
                with contextlib.suppress(OSError):
                    os.unlink(part)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(part)
            raise


def check_extraction_support():
    """Refuse to run where tar archives can't be extracted safely."""
    if not hasattr(tarfile, "data_filter"):
        raise RuntimeError(
            "this Python can't extract archives safely (no tarfile 'data' filter); "
            "use 3.11.4 or newer")


def send_path(conn: Connection, path: str, progress: ProgressCB = None,
              arcname: Optional[str] = None,
              on_skip: Optional[Callable[[str], None]] = None):
    """Send a file or directory over an established connection.

    If ``path`` is a symlink, what it points to is sent, under the link's name.
    Links inside a directory are sent as links.

    Returns the number of bytes sent once the receiver has *extracted*
    everything (it closes its side only then); raises if that isn't confirmed.
    Entries that it has left out, as they are unsafe, are described to ``on_skip``, but only
    the first few of them; without that they raise `RuntimeError`, at the end. (A receiver
    before version 3.1 doesn't tell.)
    ``progress`` gets the bytes acknowledged by the peer, not merely queued. On
    any failure the peer is told, so it doesn't wait for the rest."""
    try:
        path = os.path.abspath(path)
        arcname = arcname or os.path.basename(path.rstrip(os.sep))
        if os.path.islink(path):
            path = os.path.realpath(path)
        writer = _ConnWriter(conn, progress)
        # 'w|' = streaming write; blocksize kept modest so data flows steadily.
        # (Streaming modes only need write(); the type stubs ask for a whole file.)
        with tarfile.open(  # type: ignore[call-overload]
                fileobj=writer, mode="w|", bufsize=10240) as tar:
            try:
                tar.add(path, arcname=arcname, recursive=True)
                tar.close()
            except BaseException:
                # Closing the archive writes what it has buffered. With a stalled
                # peer that would block, and the peer never hear of the failure.
                writer.failed = True
                raise
        conn.send_eof()
        while not conn.wait_sent(timeout=0.25):
            if progress:
                progress(conn.bytes_acked)
        skipped = _read_result(conn)
    except BaseException as e:
        conn.abort(_reason(e))
        raise
    for why in skipped:
        if on_skip is None:
            raise RuntimeError(f"the receiver left out unsafe entries, such as: {why}")
        on_skip(why)
    return writer.n


def _write_result(conn: Connection, skipped: list[str]):
    """Tell the sender what became of its files: a JSON object, of which it ignores what it
    doesn't know. Versions before 3.1 send none, and ignore all of it."""
    shown: list[str] = []
    size = 0
    for why in skipped:
        size += len(json.dumps(why[:MAX_REASON]))
        if size > MAX_SHOWN:
            shown.append(f"... and {len(skipped) - len(shown)} more")
            break
        shown.append(why[:MAX_REASON])
    conn.send(json.dumps({"skipped": shown}).encode())


def _read_result(conn: Connection) -> list[str]:
    """-> what was left out. This is up to the end of the stream."""
    data = bytearray()
    while chunk := conn.recv():
        data += chunk
        if len(data) > MAX_RESULT:
            raise RuntimeError("invalid answer from the receiver")
    try:
        skipped = json.loads(data).get("skipped", []) if data else []
        if not isinstance(skipped, list) or not all(isinstance(why, str) for why in skipped):
            raise ValueError
    except (ValueError, TypeError, AttributeError, RecursionError):
        raise RuntimeError("invalid answer from the receiver") from None
    return ["".join(c if c.isprintable() else "?" for c in why) for why in skipped]


def recv_path(conn: Connection, dest: str = ".", progress: ProgressCB = None,
              on_skip: Optional[Callable[[str], None]] = None):
    """Receive and extract into ``dest``. Returns the number of bytes received.

    Entries that would be unsafe to extract (absolute or escaping links,
    device files, ...) raise `tarfile.FilterError`, or, if ``on_skip`` is given,
    are left out and described to it. On any failure the peer is told. Files are
    replaced one by one, each once it has been received completely."""
    try:
        check_extraction_support()
        skipped = []

        def safe(member, dest_path):
            try:
                return tarfile.data_filter(member, dest_path)
            except tarfile.FilterError as e:
                if on_skip is None:
                    raise
                on_skip(str(e))
                skipped.append(str(e))
                return None

        os.makedirs(dest, exist_ok=True)
        reader = _ConnReader(conn, progress)
        with _TarFile.open(fileobj=reader, mode="r|") as tar:  # type: ignore[call-overload]
            tar.extractall(dest, filter=safe)
        reader.read()  # up to EOF: the sender finished without an error
        # From here on we have everything; only the sender's confirmation can be missing.
        with contextlib.suppress(ConnectionError):
            _write_result(conn, skipped)
            conn.close(timeout=10.0)
        return reader.n
    except BaseException as e:
        conn.abort(_reason(e))
        raise


def _reason(e: BaseException) -> str:
    return "interrupted" if isinstance(e, KeyboardInterrupt) else (
        str(e) or type(e).__name__)


def human(n: float) -> str:
    if n < 1024:
        return f"{int(n)} B"
    for unit in ("KiB", "MiB", "GiB"):
        n /= 1024
        if n < 1024:
            return f"{n:.1f} {unit}"
    return f"{n / 1024:.1f} TiB"


class RateMeter:
    """A progress callback that logs the throughput. Records made on the way have a
    ``progress`` attribute, so that a handler can redraw or drop them."""

    def __init__(self, label: str, every: float = 0.5):
        self.label = label
        self.every = every
        self.start = time.monotonic()
        self.last = 0.0

    def __call__(self, n: int):
        now = time.monotonic()
        if now - self.last < self.every:
            return
        self.last = now
        dt = now - self.start
        rate = n / dt if dt > 0 else 0
        log.info("%s: %s  (%s/s)", self.label, human(n), human(rate),
                 extra={"progress": True})

    def done(self, n: int):
        dt = max(1e-9, time.monotonic() - self.start)
        log.info("%s: %s in %.1fs (%s/s)", self.label, human(n), dt, human(n / dt))
