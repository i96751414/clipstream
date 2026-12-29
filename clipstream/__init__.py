"""clipstream: a reliable full-duplex byte stream over a shared clipboard."""

from .clipboard import ClipboardTransport, get_backend
from .mux import Mux, Stream, StreamError
from .stream import Connection, ConnectionError, ConnectionTimeout
from .transport import (
    ClipboardBusy, ClipboardError, Holds, InMemoryTransport, SharedSlot, Transport,
    TransportBusy, TransportError,
)
from .via import ViaTransport

__all__ = [
    "Connection", "ConnectionError", "ConnectionTimeout", "Holds", "InMemoryTransport",
    "Mux", "SharedSlot", "Stream", "StreamError",
    "ClipboardBusy", "ClipboardError", "ClipboardTransport",
    "Transport", "TransportBusy", "TransportError", "ViaTransport",
    "get_backend",
]
__version__ = "4.0.0"
