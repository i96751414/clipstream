"""clipstream: a reliable full-duplex byte stream over a shared clipboard."""

from .clipboard import ClipboardTransport, get_backend
from .stream import Connection, ConnectionError, ConnectionTimeout
from .transport import (
    ClipboardBusy, ClipboardError, InMemoryTransport, SharedSlot, Transport,
    TransportBusy, TransportError,
)

__all__ = [
    "Connection", "ConnectionError", "ConnectionTimeout", "InMemoryTransport",
    "SharedSlot", "ClipboardBusy", "ClipboardError", "ClipboardTransport",
    "Transport", "TransportBusy", "TransportError", "get_backend",
]
__version__ = "3.0.0"
