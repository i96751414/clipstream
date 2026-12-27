"""Raw bytes, both ways, over a :class:`Connection`: like netcat, for connecting
two programs through the clipboard."""

from __future__ import annotations

import threading
import time
from typing import Optional, Protocol

from .stream import Connection, ConnectionError

CHUNK = 64 * 1024
NOT_READY = 0.01             # pause when a non-blocking file has nothing for us


class Source(Protocol):
    """An unbuffered file: `read` returns what there is, not a full chunk."""
    def read(self, size: int, /) -> Optional[bytes]: ...


class Sink(Protocol):
    """An unbuffered file: `write` may take only a part."""
    def write(self, data: memoryview, /) -> Optional[int]: ...
    def close(self) -> None: ...


def pipe(conn: Connection, source: Source, sink: Sink, until_peer_ends: bool = False) -> None:
    """Send ``source`` to the peer and write what it sends to ``sink``.

    Each direction ends on its own: ``sink`` is closed when the peer's stream ends,
    so its reader can still answer. Returns once both have ended. With
    ``until_peer_ends`` the peer's end is also ours: for a ``source`` that may never
    end, such as a terminal. On any failure the peer is told, so it can't take what
    it got for everything."""
    failed: list[Exception] = []
    sending = threading.Lock()

    def forward() -> None:
        try:
            while data := _read(source):
                with sending:
                    conn.send(data)
            conn.send_eof()
        except Exception as e:  # noqa: BLE001 - raised by the caller
            failed.append(e)
            conn.abort(str(e) or type(e).__name__)

    try:
        # A daemon, as nothing can interrupt a blocked read.
        threading.Thread(target=forward, name="clipstream-pipe", daemon=True).start()
        while data := conn.recv():
            _write(sink, data)
        sink.close()
        if until_peer_ends:
            # Let it finish what it has read; from now on it may not send. Short
            # waits, as on Windows nothing interrupts a long one.
            while not sending.acquire(timeout=0.25):
                pass
            conn.send_eof()
        conn.wait_sent()
        if failed:
            raise failed[0]
    except ConnectionError:
        if failed:
            raise failed[0] from None
        raise
    except BaseException as e:
        conn.abort("interrupted" if isinstance(e, KeyboardInterrupt)
                   else str(e) or type(e).__name__)
        raise


def _read(source: Source) -> bytes:
    while (data := source.read(CHUNK)) is None:  # not to be mistaken for the end
        time.sleep(NOT_READY)
    return data


def _write(sink: Sink, data: bytes) -> None:
    left = memoryview(data)
    while left:
        n = sink.write(left)
        if n is None:
            time.sleep(NOT_READY)
        else:
            left = left[n:]
