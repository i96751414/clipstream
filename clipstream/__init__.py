"""clipstream: a reliable full-duplex byte stream over a shared clipboard."""

from .stream import (
    Connection, ConnectionError, ConnectionTimeout, InMemoryTransport, SharedSlot,
)
from .clipboard import (
    ClipboardBusy, ClipboardError, ClipboardTransport, get_backend,
)

__all__ = [
    "Connection", "ConnectionError", "ConnectionTimeout", "InMemoryTransport",
    "SharedSlot", "ClipboardBusy", "ClipboardError", "ClipboardTransport",
    "get_backend",
]
__version__ = "3.0.0"
