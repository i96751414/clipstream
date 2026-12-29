"""Small helpers that any module may use, and that don't justify one of their own."""

from __future__ import annotations


def printable(text: str | bytes, instead: str = "?") -> str:
    """Text from elsewhere, such as the peer, safe to show: on one line, with ``instead`` for each
    character that could do something to a terminal. Bytes should be UTF-8: what isn't shows as
    U+FFFD."""
    if isinstance(text, bytes):
        text = text.decode("utf-8", "replace")
    return "".join(c if c.isprintable() else instead for c in text)
