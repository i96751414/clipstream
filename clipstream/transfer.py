"""File and folder transfer on top of a :class:`Connection`.

The payload is a streamed tar archive, so a file or a whole directory tree is
sent uniformly without a temp copy: the archive is produced on the fly on the
sender and extracted on the fly on the receiver. Per-frame crc/HMAC already
guard integrity; extraction uses the tar 'data' filter to prevent path
traversal from a crafted archive.
"""

from __future__ import annotations

import contextlib
import errno
import json
import logging
import os
import secrets
import shutil
import tarfile
import time
from collections.abc import Callable
from typing import IO, Never, Optional, Self

from .stream import Connection, ConnectionError

log = logging.getLogger("clipstream")

ProgressCB = Optional[Callable[[int], None]]
AnyPath = str | bytes | os.PathLike[str] | os.PathLike[bytes]

MAX_REASON = 200             # characters for an entry that was left out
MAX_SHOWN = 3500             # bytes for all of them: the sender must get that in time
MAX_RESULT = 64 * 1024       # that we take from the receiver
MAX_LISTED = 1024 * 1024     # bytes for all of them, where they are shown in full
MAX_HEADER = 256 * 1024      # bytes of long names and the like, for one entry
FOLDER_SIZE = 500            # bytes in memory, and its name. tarfile keeps all until the end
MAX_FOLDERS = 256 * 1024 * 1024  # bytes for all of them
MAX_PADDING = 1024 * 1024    # zeros after the end of an archive. We send less than 10 KiB


class _ConnWriter:
    def __init__(self, conn: Connection, progress: ProgressCB = None) -> None:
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
    def __init__(self, conn: Connection, progress: ProgressCB = None) -> None:
        self.conn = conn
        self.n = 0
        self.progress = progress
        self._ended = False

    def read(self, size: int) -> bytes:
        data = self.conn.recv_exact(size)
        if not data:
            if self._ended:
                # To pass over what is left out, tarfile reads as much as the entry claims
                # to have, whether it comes or not. That could take for ever.
                raise tarfile.ReadError("damaged archive: unexpected end of data")
            self._ended = True
        self.n += len(data)
        if self.progress:
            self.progress(self.n)
        return data


class _TarInfo(tarfile.TarInfo):
    """Checks the headers of an archive that we receive. They come from a peer that may be
    malicious, and tarfile limits nothing."""

    @classmethod
    def fromtarfile(cls, archive: tarfile.TarFile) -> Self:
        try:
            info = super().fromtarfile(archive)
        except tarfile.EOFHeaderError:  # type: ignore[attr-defined]
            raise  # the proper end
        except tarfile.HeaderError as e:
            # tarfile would take this for the end too, and we would lose what follows.
            raise tarfile.ReadError(f"damaged archive: {e}") from None
        if info.issparse():
            raise tarfile.ReadError(NOT_OURS)
        return info

    def _proc_member(self, archive: _TarFile) -> Self:
        # Meant to be overridden, says tarfile. It is called for each header.
        if self.type in (tarfile.XGLTYPE, tarfile.GNUTYPE_SPARSE):
            raise tarfile.ReadError(NOT_OURS)
        if self.type in (tarfile.XHDTYPE, tarfile.SOLARIS_XHDTYPE,
                         tarfile.GNUTYPE_LONGNAME, tarfile.GNUTYPE_LONGLINK):
            archive.header_size += abs(self.size)  # yes, it can be negative
            if archive.header_size > MAX_HEADER:
                raise tarfile.ReadError("damaged archive: a header is too long")
        info: Self = super()._proc_member(archive)  # type: ignore[misc]
        return info

    def _proc_gnusparse_10(self, *_: object) -> Never:
        raise tarfile.ReadError(NOT_OURS)  # this would read a list of any length


# Sparse files, and headers for all that follows: they take memory without a limit.
NOT_OURS = "damaged archive: it has entries that clipstream never sends"


class _TarWriter(tarfile.TarFile):
    """Leaves nothing out silently."""

    def gettarinfo(self, name: Optional[AnyPath] = None, arcname: Optional[str] = None,
                   fileobj: Optional[IO[bytes]] = None) -> tarfile.TarInfo:
        info = super().gettarinfo(name, arcname, fileobj)
        if info is None:
            # A socket, which an archive can't hold. Say that it is a named pipe: the
            # receiver leaves that out as well, and both sides report it.
            info = self.tarinfo(str(arcname or name).replace(os.sep, "/"))
            info.type = tarfile.FIFOTYPE
        return info


class _TarFile(tarfile.TarFile):
    """Files get their name once they are complete. Until then, one that was there
    before stays as it is, and a broken transfer leaves no partial one.

    Entries are forgotten once they are extracted, however many there are."""

    tarinfo = _TarInfo
    limit_folders = True
    header_size = 0              # of the long names and the like of the current entry
    _folders = 0                 # bytes that they take in memory
    _current = ""

    def next(self) -> Optional[tarfile.TarInfo]:
        self.header_size = 0
        info = super().next()
        self.members.clear()  # type: ignore[attr-defined]
        if info is not None:
            self._current = info.name
            if info.isdir():
                # extractall() keeps these, to set their times at the end.
                info.pax_headers = {}
                info.linkname = info.uname = info.gname = ""
                self._folders += FOLDER_SIZE + len(info.name)
                if self.limit_folders and self._folders > MAX_FOLDERS:
                    raise tarfile.ReadError("the archive has too many folders; "
                                            "`recv --no-folder-limit` takes them")
        return info

    def getmembers(self) -> Never:
        """tarfile looks here for a file to copy, if it can't make a link to it. In a stream
        that file has passed, and searching for it would skip all that is still to come."""
        raise tarfile.ReadError(
            f"can't make the link {self._current!r}: it isn't allowed here, or what it "
            "links to is missing")

    def finish(self) -> None:
        """After the last entry: read up to the end of the stream."""
        rest = self.fileobj.read(MAX_PADDING + 1)
        if len(rest) > MAX_PADDING or any(rest):
            raise tarfile.ReadError("damaged archive: there is more after the end")

    def makefile(self, tarinfo: tarfile.TarInfo, targetpath: AnyPath) -> None:
        assert isinstance(targetpath, str)  # extractall() has joined it with the name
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


def check_extraction_support() -> None:
    """Refuse to run where tar archives can't be extracted safely."""
    if not hasattr(tarfile, "data_filter"):
        raise RuntimeError(
            "this Python can't extract archives safely (no tarfile 'data' filter); "
            "use 3.11.4 or newer")


def extraction_has_known_holes() -> bool:
    """True if the 'data' filter of this Python lets a crafted archive write outside the
    destination: CVE-2025-4517 and others, fixed in 3.11.13, 3.12.11 and 3.13.4. (Not told by
    the version, as Linux distributions fix older ones. This came with the fix.)"""
    return not hasattr(tarfile, "LinkFallbackError")


def check_destination(dest: str) -> None:
    """Raise `OSError` if `recv_path` can't use ``dest``, as far as one can tell without
    making it."""
    if not dest:
        raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), dest)
    # Go up as makedirs() does. abspath() would get "link/.." wrong.
    path = dest
    while not os.path.lexists(path) and os.path.dirname(path) != path:
        path = os.path.dirname(path) or os.curdir
    if not os.path.isdir(path):
        raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), path)
    # If it exists, we may only need to write to a folder in it.
    if path != dest and not os.access(path, os.W_OK | os.X_OK):
        raise PermissionError(errno.EACCES, os.strerror(errno.EACCES), path)


def send_path(conn: Connection, path: str, progress: ProgressCB = None,
              arcname: Optional[str] = None,
              on_skip: Optional[Callable[[str], None]] = None) -> int:
    """Send a file or directory over an established connection.

    If ``path`` is a symlink, what it points to is sent, under the link's name.
    Links inside a directory are sent as links.

    Returns the number of bytes sent once the receiver has *extracted*
    everything (it says what it left out, and closes its side, only then); raises if that
    isn't confirmed.
    Entries that it has left out, as they are unsafe, are described to ``on_skip``, but only
    the first few of them; without that they raise `RuntimeError`, at the end.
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
        with _TarWriter.open(  # type: ignore[call-overload]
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


class SkipList:
    """Collects what is left out, for ``on_skip``: what fits in ``room`` bytes, and how many
    more there were."""

    def __init__(self, room: int = MAX_LISTED) -> None:
        self._room = room
        self._shown: list[str] = []
        self._more = 0

    def add(self, why: str) -> None:
        if not self._more:
            self._room -= len(json.dumps(why))
            if self._room >= 0:
                self._shown.append(why)
                return
        self._more += 1

    def lines(self) -> list[str]:
        return self._shown + ([f"... and {self._more} more"] if self._more else [])


def _write_result(conn: Connection, skipped: SkipList) -> None:
    """Tell the sender what became of its files: a JSON object, of which it ignores what it
    doesn't know."""
    conn.send(json.dumps({"skipped": skipped.lines()}).encode())


NO_ANSWER = "the receiver didn't properly say what it left out, so files may be missing"


def _read_result(conn: Connection) -> list[str]:
    """-> what was left out. This is up to the end of the stream. Without it we don't know that
    all has arrived, so that is an error."""
    data = bytearray()
    while chunk := conn.recv():
        data += chunk
        if len(data) > MAX_RESULT:
            raise RuntimeError(NO_ANSWER)
    try:
        skipped = json.loads(data)["skipped"]
        if not isinstance(skipped, list) or not all(isinstance(why, str) for why in skipped):
            raise ValueError
    except (ValueError, TypeError, KeyError, RecursionError):
        raise RuntimeError(NO_ANSWER) from None
    return ["".join(c if c.isprintable() else "?" for c in why) for why in skipped]


def recv_path(conn: Connection, dest: str = ".", progress: ProgressCB = None,
              on_skip: Optional[Callable[[str], None]] = None, limit_folders: bool = True) -> int:
    """Receive and extract into ``dest``. Returns the number of bytes received.

    Entries that would be unsafe to extract (absolute or escaping links,
    device files, ...) raise `tarfile.FilterError`, or, if ``on_skip`` is given,
    are left out and described to it. On any failure the peer is told. Files are
    replaced one by one, each once it has been received completely.

    Folders take up memory until the end. With more than `MAX_FOLDERS` bytes of them this
    fails, unless ``limit_folders`` is false.

    Some versions of Python don't notice all unsafe entries: see
    `extraction_has_known_holes`."""
    try:
        check_extraction_support()
        skipped = SkipList(MAX_SHOWN)

        def safe(member: tarfile.TarInfo, dest_path: str) -> Optional[tarfile.TarInfo]:
            try:
                return tarfile.data_filter(member, dest_path)
            except tarfile.FilterError as e:
                if on_skip is None:
                    raise
                on_skip(str(e))
                skipped.add(str(e)[:MAX_REASON])
                return None

        os.makedirs(dest, exist_ok=True)
        reader = _ConnReader(conn, progress)
        try:
            with _TarFile.open(  # type: ignore[call-overload]
                    fileobj=reader, mode="r|") as tar:
                tar.limit_folders = limit_folders
                tar.extractall(dest, filter=safe)  # noqa: S202 - `safe` checks each entry
                tar.finish()  # raises if the sender didn't finish without an error
        except (ValueError, OverflowError, RecursionError) as e:
            # From tarfile, or from Python for a name or a time that can't be.
            raise tarfile.ReadError(f"can't extract the archive: {e}") from e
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

    def __init__(self, label: str, every: float = 0.5) -> None:
        self.label = label
        self.every = every
        self.start = time.monotonic()
        self.last = 0.0

    def __call__(self, n: int) -> None:
        now = time.monotonic()
        if now - self.last < self.every:
            return
        self.last = now
        dt = now - self.start
        rate = n / dt if dt > 0 else 0
        log.info("%s: %s  (%s/s)", self.label, human(n), human(rate),
                 extra={"progress": True})

    def done(self, n: int) -> None:
        dt = max(1e-9, time.monotonic() - self.start)
        log.info("%s: %s in %.1fs (%s/s)", self.label, human(n), dt, human(n / dt))
