"""What the protocol engine needs from its medium: the :class:`Transport` port.

A transport is a shared slot, such as a clipboard, or one for each direction, with
three operations:

* ``read(n)`` -> the bytes it holds now, or at most the first ``n``; ``b""`` if there
  certainly are none, as when someone copied an image, so that a frame it replaced is known
  to be lost; ``None`` if the slot can't be read right now, so look again
* ``write(data)``: a frame. ``holds`` says which bytes it may have
* ``token()`` -> a cheap value that is another one when the content may have
  changed, or ``None`` if the platform can't offer one (then the engine
  falls back to comparing what it reads). It is only compared for equality.

``holds`` says what the slot can hold, and so what ``write()`` gets: any bytes, or only ASCII
characters. A transport stores and returns them as they are. How a frame is encoded to fit is
none of its business.

``same_slot`` says that ``write()`` replaces what ``read()`` returns. If there is a slot
for each direction, or that isn't known, set it to False: or a frame of the peer that
arrives as we write could pass for our own, and be missed until it is sent again.

``read()`` always starts at the beginning: unlike with a file, the next call doesn't go on
from where the last one ended. We only ask for as much as a frame can have, so that not all
of what someone has copied has to be loaded, however much that is.

A clipboard is shared with every other program, so "busy" is normal: transports
raise :class:`TransportBusy` for failures worth retrying and a plain
:class:`TransportError` for permanent ones. An ``OSError`` is retried, too.
"""

from __future__ import annotations

import logging
import threading
from enum import Enum
from types import TracebackType
from typing import Optional, Self

log = logging.getLogger("clipstream")


class TransportError(RuntimeError):
    """The transport can't be used."""


class TransportBusy(TransportError):
    """The transport can't be used right now; try again."""


# The names from when the clipboard was the only transport.
ClipboardError = TransportError
ClipboardBusy = TransportBusy


class Holds(Enum):
    """What a slot can hold without changing it."""
    BYTES = "any bytes"
    ASCII = "ASCII text"


class Transport:
    holds = Holds.BYTES
    same_slot = True

    def read(self, n: Optional[int] = None) -> Optional[bytes]:
        raise NotImplementedError

    def write(self, data: bytes) -> None:
        raise NotImplementedError

    def token(self) -> Optional[object]:
        return None

    def close(self) -> None:
        """Call this when done, or at the latest before the program ends. What was written last
        then stays, for the other side. Raises `TransportError` if it doesn't. Leaving a
        ``with`` block does the same."""

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException],
                 tb: Optional[TracebackType]) -> None:
        try:
            self.close()
        except TransportError as e:
            if exc_type is None:
                raise
            log.warning("warning: %s", e)  # what went wrong first matters more


# --------------------------------------------------------------------------
# In-memory transport for tests: a single shared slot with last-writer-wins
# semantics, modelling a real clipboard.
# --------------------------------------------------------------------------
class SharedSlot:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._data: Optional[bytes] = None
        self._token = 0

    def read(self) -> Optional[bytes]:
        with self._lock:
            return self._data

    def write(self, data: bytes) -> None:
        with self._lock:
            self._data = data
            self._token += 1

    def token(self) -> int:
        with self._lock:
            return self._token


class InMemoryTransport(Transport):
    def __init__(self, slot: SharedSlot) -> None:
        self.slot = slot

    def read(self, n: Optional[int] = None) -> Optional[bytes]:
        held = self.slot.read()
        return held and held[:n]

    def write(self, data: bytes) -> None:
        self.slot.write(data)

    def token(self) -> int:
        return self.slot.token()
