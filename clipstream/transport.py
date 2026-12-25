"""What the protocol engine needs from its medium: the :class:`Transport` port.

A transport is a single shared text slot, such as a clipboard, with three operations:

* ``read()``  -> current text; ``""`` if there certainly is none, as when someone
  copied an image, so that a frame it replaced is known to be lost; ``None`` if the
  slot can't be read right now, so look again
* ``write(text)``
* ``token()`` -> a cheap monotonically-changing value when the content may
  have changed, or ``None`` if the platform can't offer one (then the engine
  falls back to comparing the text it reads).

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
    def read(self) -> Optional[str]:
        raise NotImplementedError

    def write(self, text: str) -> None:
        raise NotImplementedError

    def token(self) -> Optional[int]:
        return None


# --------------------------------------------------------------------------
# In-memory transport for tests: a single shared slot with last-writer-wins
# semantics, modelling a real clipboard.
# --------------------------------------------------------------------------
class SharedSlot:
    def __init__(self):
        self._lock = threading.Lock()
        self._text = None
        self._token = 0

    def read(self):
        with self._lock:
            return self._text

    def write(self, text):
        with self._lock:
            self._text = text
            self._token += 1

    def token(self):
        with self._lock:
            return self._token


class InMemoryTransport(Transport):
    def __init__(self, slot: SharedSlot):
        self.slot = slot

    def read(self):
        return self.slot.read()

    def write(self, text):
        self.slot.write(text)

    def token(self):
        return self.slot.token()
