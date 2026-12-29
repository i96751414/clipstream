"""Running a command, but only for so long, and taking only so much of what it prints."""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from typing import IO, Any, Optional

Talk = Callable[[subprocess.Popen[bytes]], None]
PIECE = 16 * 1024 * 1024  # bytes: asking for more at once is slow, and reserves the memory


def into(got: list[bytes], n: Optional[int]) -> Talk:
    """For `run`: puts all that the command prints into ``got``, or at most its first ``n`` bytes.
    The command may fail then, as nobody reads the rest."""
    def talk(p: subprocess.Popen[bytes]) -> None:
        assert p.stdout is not None
        with p.stdout as pipe:
            got.append(read_from(pipe, n))
    return talk


def feed(data: bytes) -> Talk:
    """For `run`: gives the command ``data`` on its standard input."""
    def talk(p: subprocess.Popen[bytes]) -> None:
        assert p.stdin is not None
        with contextlib.suppress(OSError), p.stdin as pipe:  # it may end without reading
            pipe.write(data)
    return talk


def read_from(source: IO[bytes], n: Optional[int]) -> bytes:
    """All that is left in it, or at most the next ``n`` bytes."""
    if n is None:
        return source.read()
    parts = []
    while n > 0 and (part := source.read(min(n, PIECE))):
        parts.append(part)
        n -= len(part)
    return b"".join(parts)


def run(command: str | list[str], talk: Talk, seconds: float, *, own_group: bool,
        **pipes: Any) -> int:
    """Run it, and ``talk`` to it meanwhile, which has to close the pipes -> its exit status.
    If that takes longer, it is killed, and `subprocess.TimeoutExpired` raised. With
    ``own_group`` that includes what it has started, but not on Windows."""
    end = time.monotonic() + seconds
    p = subprocess.Popen(command, start_new_session=own_group, **pipes)
    # In a thread, as it may hang, or whatever it has started keep its output open for ever.
    talker = threading.Thread(target=talk, args=(p,), daemon=True)
    talker.start()
    talker.join(seconds)
    try:
        if talker.is_alive():
            raise subprocess.TimeoutExpired(command, seconds)
        return p.wait(max(0.0, end - time.monotonic()))
    except subprocess.TimeoutExpired:
        _kill(p, own_group)
        raise


def _kill(p: subprocess.Popen[bytes], own_group: bool) -> None:
    if own_group and sys.platform != "win32":
        with contextlib.suppress(OSError):  # it may just have ended
            os.killpg(p.pid, signal.SIGKILL)
    else:
        p.kill()
    with contextlib.suppress(subprocess.TimeoutExpired):  # if it is stuck in a network drive
        p.wait(1)
