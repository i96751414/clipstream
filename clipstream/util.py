"""Small helpers that any module may use, and that don't justify one of their own."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import Optional

MAX_WAIT = 0.25              # Windows holds back Ctrl+C until a lock wait returns


def printable(text: str | bytes, instead: str = "?") -> str:
    """Text from elsewhere, such as the peer, safe to show: on one line, with ``instead`` for each
    character that could do something to a terminal. Bytes should be UTF-8: what isn't shows as
    U+FFFD."""
    if isinstance(text, bytes):
        text = text.decode("utf-8", "replace")
    return "".join(c if c.isprintable() else instead for c in text)


def wait_until(cond: threading.Condition, pred: Callable[[], object],
               timeout: Optional[float]) -> bool:
    """Like ``cond.wait_for``, but Ctrl+C gets through on every platform.
    -> whether ``pred`` holds"""
    end = None if timeout is None else time.monotonic() + timeout
    while True:
        left = MAX_WAIT if end is None else min(end - time.monotonic(), MAX_WAIT)
        if cond.wait_for(pred, max(left, 0.0)):
            return True
        if end is not None and time.monotonic() >= end:
            return False
