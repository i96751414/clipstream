"""A file, or commands, in place of the clipboard: the `Transport` behind ``--via``.

An address is ``KIND:...``. The kinds are

* ``file:PATH``: a file that is replaced as a whole by each write
* ``cmd:COMMAND``: to read, a command that prints the content; to write, one that gets it on
  standard input. It runs without a shell.

A file holds any bytes. Of a command we only expect that it can handle ASCII text, as many
can't handle anything else, or only on some systems.

Reading and writing can use different addresses, also of different kinds. What we read was
written by someone else, so `FrameLink` limits its size. The commands are only ever our own.
"""

from __future__ import annotations

import contextlib
import errno
import os
import re
import secrets
import shlex
import stat
import subprocess
import sys
import tempfile
import threading
import time
from typing import IO, Optional

from . import command
from .encoding import looks_like_frame
from .transport import Holds, Transport, TransportBusy, TransportError

COMMAND_TIMEOUT = 5.0        # seconds before a command that hangs is killed
MAX_COMPLAINT = 200          # characters of what a failed command says that we pass on
FIRST_READS = 20             # tries to see what a file holds that we are going to replace,
RETRY = 0.05                 # and seconds between them
PATIENCE = 0.1               # seconds to wait until a file on Windows isn't in use
START = 1024                 # bytes that show whether it is a frame
# What we get if only the file is ours to write, not the folder; or if the file is another
# user's, in a folder like /tmp, where everyone can only replace their own; or if a drive
# doesn't let us give the new file the permissions of the old one.
NOT_REPLACEABLE = {errno.EACCES, errno.EPERM, errno.EBUSY, errno.EROFS, errno.ENOTSUP,
                   errno.EOPNOTSUPP, errno.ENOSYS}


class FileSlot:
    """Reads and writes ``path``, which the peer may do as another user. A file that doesn't
    exist, or is empty, holds nothing yet."""

    kind = "file"
    holds = Holds.BYTES
    poll = 0.005   # seconds between looks: while nothing changes, one is almost free
    RECHECK = 0.5  # seconds after which token() changes in any case, as a network drive may
                   # tell us old times and sizes

    def __init__(self, path: str) -> None:
        folder, name = os.path.split(os.path.abspath(path))
        self.path = os.path.join(os.path.realpath(folder), name)
        # Mode, owner and group, if it exists.
        self._access: Optional[tuple[int, int, int]] = None
        if not os.path.isdir(folder):
            raise TransportError(f"no such folder: {folder}")
        if os.path.islink(self.path):
            # Writing would replace the link. And another user may have put it there.
            raise TransportError(f"{self.path} is a link: give the file itself")
        with contextlib.suppress(FileNotFoundError):
            found = os.stat(self.path)
            if not stat.S_ISREG(found.st_mode):
                raise TransportError(f"not a file: {self.path}")
            self._access = stat.S_IMODE(found.st_mode), found.st_uid, found.st_gid

    def check_unused(self) -> None:
        """Raise an error if the file holds anything but a frame, as we would replace it."""
        for left in reversed(range(FIRST_READS)):
            try:
                held = self.read(START)
                break
            except TransportBusy as e:  # on Windows perhaps only for a moment
                if not left:
                    raise TransportError(f"{e}. If it holds something else, that would be lost: "
                                         "delete it, or choose another file") from None
                time.sleep(RETRY)
        if held is not None and not looks_like_frame(held):
            raise TransportError(f"{self.path} holds something else, which would be lost: "
                                 "delete it, or choose another file")

    def read(self, n: Optional[int] = None) -> Optional[bytes]:
        try:
            fd = self._open(os.O_RDONLY)
            if fd is None:
                return b""
            with open(fd, "rb") as fh:
                data = command.read_from(fh, n)
        except FileNotFoundError:
            return None
        except OSError as e:  # on Windows also while the peer replaces it
            raise TransportBusy(f"can't read {self.path}: {e.strerror}") from None
        return _received(data, n)

    def write(self, data: bytes) -> None:
        try:
            try:
                self._replace(data)
            except OSError as e:
                if sys.platform == "win32" or e.errno not in NOT_REPLACEABLE:
                    raise
                self._overwrite(data, e)
        except OSError as e:  # on Windows also while the peer reads it
            raise TransportBusy(f"can't write {self.path}: {e.strerror}") from None

    def token(self) -> Optional[object]:
        recheck = int(time.monotonic() / self.RECHECK)
        try:
            now = os.stat(self.path)
        except OSError:  # read() says what is wrong, if anything
            return recheck
        return recheck, now.st_mtime_ns, now.st_size, now.st_ino

    def _open(self, flags: int) -> Optional[int]:
        """None if it isn't a file. Whoever can write to the folder could put something else
        there, such as a named pipe to block us."""
        for name in ("O_BINARY", "O_NOFOLLOW", "O_NONBLOCK"):
            flags |= getattr(os, name, 0)
        fd = os.open(self.path, flags)
        if stat.S_ISREG(os.fstat(fd).st_mode):
            return fd
        os.close(fd)
        return None

    def _replace(self, data: bytes) -> None:
        """In one step, so that nobody sees a part of it. The old file may be someone else's,
        as only the folder has to be writable."""
        folder, name = os.path.split(self.path)
        new = os.path.join(folder, f".{name}.{secrets.token_hex(4)}.tmp")
        try:
            # A new slot gets the usual permissions, for the peer to read. Else nobody else may
            # until it has those of the old one.
            fd = os.open(new, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
                         0o600 if self._access else 0o666)
            with open(fd, "wb") as fh:
                self._keep_access(fd)
                fh.write(data)
            self._swap_in(new)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(new)
            raise

    def _swap_in(self, new: str) -> None:
        """Windows refuses while someone has the old file open, such as the peer to read it. It may
        do that most of the time, so with one try per look we might not get a turn for so long
        that it takes us for gone."""
        end = time.monotonic() + PATIENCE
        while True:
            try:
                return os.replace(new, self.path)
            except PermissionError:
                if sys.platform != "win32" or time.monotonic() >= end:
                    raise
            time.sleep(0.001)

    def _keep_access(self, fd: int) -> None:
        """Not by name: another user may have put a link in its place."""
        if self._access is None or sys.platform == "win32":  # there it comes from the folder
            return
        (shown, owner, group), made = self._access, os.fstat(fd)
        mode = shown & 0o666
        if group != made.st_gid:
            try:
                os.fchown(fd, -1, group)
            except OSError:
                # We aren't in that group. So neither ours nor the others, who now include
                # that one, get more than both had.
                both = mode >> 3 & mode & 0o7
                shown = mode = mode & 0o600 | both << 3 | both
        # Some drives show the same for all files, and can't change it.
        if stat.S_IMODE(made.st_mode) not in (mode, shown):
            os.fchmod(fd, mode)
        if owner != made.st_uid:  # it may be the only one who can read it, besides root
            with contextlib.suppress(OSError):  # only root can do that
                os.fchown(fd, owner, -1)

    def _overwrite(self, data: bytes, why: OSError) -> None:
        """The peer may see a part, but the checksum doesn't let that pass. As soon as it sees all
        of the frame it may answer, whatever follows it, so our last step has to be to write.
        And the file has to grow with that, or token() may not tell a part from all of it."""
        try:
            fd = self._open(os.O_WRONLY)
        except OSError:
            raise why from None
        if fd is None:
            raise why
        with open(fd, "wb") as fh:
            if os.fstat(fd).st_nlink > 1:
                raise why  # someone may have linked another file of ours there
            fh.truncate(0)
            fh.write(data)


class Command:
    """A command of the user that reads the slot, writes to it, or prints a token for it."""

    kind = "cmd"
    holds = Holds.ASCII
    poll = 0.03
    RECHECK = 2.0  # like that of `FileSlot`, but here a look costs more

    def __init__(self, line: str, token: Optional[Command] = None) -> None:
        self._command = _split(line)
        # For messages. Not all of it, as it may have secrets.
        quoted, plain = re.findall(r'"([^"]+)"|(\S+)', line)[0]
        self._name = os.path.basename(quoted or plain)
        self._token = token
        self._complaints = tempfile.TemporaryFile()  # its standard error
        self._running = threading.Lock()
        self._closed = False

    def close(self) -> None:
        self._closed = True
        with self._running:  # it soon ends, or is killed
            pass
        if self._token is not None:
            self._token.close()

    def read(self, n: Optional[int] = None) -> Optional[bytes]:
        # While a command writes to something, that may be empty for a moment. So this must
        # not pass for a frame that got lost, or we would replace the peer's.
        return _received(self._output(n), n)

    def write(self, data: bytes) -> None:
        def feed(p: subprocess.Popen[bytes]) -> None:
            assert p.stdin is not None
            with contextlib.suppress(OSError), p.stdin as pipe:  # it may end without reading
                pipe.write(data)

        self._run(feed, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL)

    def token(self) -> Optional[object]:
        if self._token is None:
            return None
        # If it prints nothing, or too much, we can't tell.
        now = self._token._output(1025)
        return (int(time.monotonic() / self.RECHECK), now) if 0 < len(now) <= 1024 else None

    def _output(self, n: Optional[int]) -> bytes:
        """All that it prints, or at most the first ``n`` bytes."""
        got: list[bytes] = []
        try:
            self._run(command.into(got, n), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)
        except TransportBusy:
            if not got or n is None or len(got[0]) < n:  # else because we have stopped reading
                raise
        return got[0]

    def _run(self, talk: command.Talk, stdin: int, stdout: int) -> None:
        """Run it, and ``talk`` to it meanwhile."""
        with self._running:
            if self._closed:
                raise TransportError("closed")
            try:
                # Apart from us, so that all of it can be killed: what it has started could
                # still write an old frame.
                code = command.run(self._command, talk, COMMAND_TIMEOUT, own_group=True,
                                   stdin=stdin, stdout=stdout, stderr=self._fresh_complaints())
            except OSError as e:
                raise TransportError(f"can't run {self._name}: {e.strerror}") from None
            except subprocess.TimeoutExpired:
                raise TransportBusy(f"{self._name} did not respond") from None
            self._check(code)

    def _fresh_complaints(self) -> IO[bytes]:
        self._complaints.seek(0)
        self._complaints.truncate()
        return self._complaints

    def _check(self, code: int) -> None:
        if code:
            self._complaints.seek(0)
            said = self._complaints.read(4 * MAX_COMPLAINT).decode("utf-8", "replace")
            said = "".join(c if c.isprintable() else " " for c in said).strip()
            raise TransportBusy(f"{self._name} exited with status {code}"
                                + (f": {said[:MAX_COMPLAINT]}" if said else ""))


class ViaTransport(Transport):
    """``source``: the address to read from. ``target``: the one to write to, if it is
    another. ``token``, for a command as ``source``: the address of one that prints
    something short, and something else after every write."""

    reads_part = True

    def __init__(self, source: str, target: Optional[str] = None,
                 token: Optional[str] = None) -> None:
        (kind, where), (target_kind, to) = parse(source), parse(target or source)
        if kind == "cmd" and target is None:
            raise ValueError("reading and writing need different commands")
        if token is not None and (kind != "cmd" or parse(token)[0] != "cmd"):
            raise ValueError("a token is only for commands, and comes from one")
        self._in: FileSlot | Command = (
            FileSlot(where) if kind == "file"
            else Command(where, Command(parse(token)[1]) if token else None))
        self._out: FileSlot | Command = FileSlot(to) if target_kind == "file" else Command(to)
        if isinstance(self._out, FileSlot):
            self._out.check_unused()
        self.name = kind if kind == target_kind else f"{kind}/{target_kind}"
        self.poll = self._in.poll
        self.holds = self._out.holds
        # Of commands we can't know.
        self.same_slot = (isinstance(self._in, FileSlot) and isinstance(self._out, FileSlot)
                          and os.path.normcase(self._in.path) == os.path.normcase(self._out.path))

    def read(self, n: Optional[int] = None) -> Optional[bytes]:
        return self._in.read(n)

    def write(self, data: bytes) -> None:
        self._out.write(data)

    def token(self) -> Optional[object]:
        return self._in.token()

    def close(self) -> None:
        """Start no more commands, and wait for one that still runs: up to 5 s, then it is
        killed. Only needed if the connection has ended while one hangs."""
        for end in (self._in, self._out):
            if isinstance(end, Command):
                end.close()


def parse(address: str) -> tuple[str, str]:
    """-> (kind, the rest). Raises ValueError if that can't be right."""
    kind, _, rest = address.partition(":")
    if kind not in ("file", "cmd"):
        raise ValueError(f"{address!r} must start with file: or cmd:")
    if not rest.strip():
        raise ValueError(f"nothing after {kind}:")
    if kind == "cmd":
        _split(rest)
    return kind, rest


def _split(line: str) -> str | list[str]:
    """The arguments of a command. On Windows, each program does that itself."""
    if sys.platform == "win32":
        return line
    try:
        return shlex.split(line)
    except ValueError as e:
        raise ValueError(f"{line!r}: {e}") from None


def _received(held: bytes, n: Optional[int]) -> Optional[bytes]:
    """What `Transport.read` returns for the first ``n`` bytes of a slot, or for all: None if it
    holds nothing, see `Command.read`. A command may print a line end even then. But if there
    may be more, line ends may be all that we see of it."""
    return held if held.strip(b"\r\n") or n is not None and len(held) >= n else None
