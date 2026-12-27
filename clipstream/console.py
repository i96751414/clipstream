"""Shows log records to the person running the command line."""

from __future__ import annotations

import logging
import sys


class ConsoleHandler(logging.Handler):
    """Log records as lines on standard error, and never on standard output, which
    may carry data.

    Records with a true ``progress`` attribute are redrawn in place: each is replaced
    by the next record of any kind. They are left out if this is not a terminal.

    If nobody can see the messages we go on: the peer may still have to be told
    something. That is why this handles a lost standard error, by setting it to None."""

    def __init__(self) -> None:
        super().__init__()
        self._drawn = 0  # width of the progress shown on the current line

    def emit(self, record: logging.LogRecord) -> None:
        err = sys.stderr
        progress = getattr(record, "progress", False)
        if err is None or progress and not err.isatty():
            return
        text = self.format(record)
        # Two more than drawn, for the ^C that a terminal echoes after it.
        erase = f"\r{' ' * (self._drawn + 2)}\r" if self._drawn else ""
        self._drawn = len(text) if progress else 0
        try:
            err.write(erase + text + ("" if progress else "\n"))
            err.flush()
        except OSError:
            sys.stderr = None  # or flushing it at exit would change our status
