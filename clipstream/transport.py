"""What the protocol engine needs from its medium: the :class:`Transport` port.

A transport is a shared text slot, such as a clipboard, or one for each direction, with
three operations:

* ``read()``  -> current text; ``""`` if there certainly is none, as when someone
  copied an image, so that a frame it replaced is known to be lost; ``None`` if the
  slot can't be read right now, so look again
* ``write(text)``
* ``token()`` -> a cheap value that is another one when the content may have
  changed, or ``None`` if the platform can't offer one (then the engine
  falls back to comparing the text it reads). It is only compared for equality.

``same_slot`` says that ``write()`` replaces what ``read()`` returns. If there is a slot
for each direction, or that isn't known, set it to False: or a frame of the peer that
arrives as we write could pass for our own, and be missed until it is sent again.

``reads_part`` says that there is also ``read(n)``. It returns at most the first ``n``
characters of the text, and always from its beginning: unlike with a file, the next call
doesn't go on from there. If not all of them are ASCII, they may be fewer, and the last one
may be cut and come as U+FFFD. ``read()`` returns all of it. So we needn't load all of what
someone has copied, however much that is.

A clipboard is shared with every other program, so "busy" is normal: transports
raise :class:`TransportBusy` for failures worth retrying and a plain
:class:`TransportError` for permanent ones.
"""

from __future__ import annotations

import threading
from typing import Optional


class TransportError(RuntimeError):
    """The transport can't be used."""


class TransportBusy(TransportError):
    """The transport can't be used right now; try again."""


# The names from when the clipboard was the only transport.
ClipboardError = TransportError
ClipboardBusy = TransportBusy


class Transport:
    same_slot = True
    reads_part = False

    def read(self) -> Optional[str]:
        raise NotImplementedError

    def write(self, text: str) -> None:
        raise NotImplementedError

    def token(self) -> Optional[object]:
        return None


# --------------------------------------------------------------------------
# In-memory transport for tests: a single shared slot with last-writer-wins
# semantics, modelling a real clipboard.
# --------------------------------------------------------------------------
class SharedSlot:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._text: Optional[str] = None
        self._token = 0

    def read(self) -> Optional[str]:
        with self._lock:
            return self._text

    def write(self, text: str) -> None:
        with self._lock:
            self._text = text
            self._token += 1

    def token(self) -> int:
        with self._lock:
            return self._token


class InMemoryTransport(Transport):
    def __init__(self, slot: SharedSlot) -> None:
        self.slot = slot

    def read(self) -> Optional[str]:
        return self.slot.read()

    def write(self, text: str) -> None:
        self.slot.write(text)

    def token(self) -> int:
        return self.slot.token()
