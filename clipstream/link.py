"""Frames over a :class:`Transport`: spots new ones, tolerates a busy clipboard.

Used by the engine thread only, without the connection's lock held."""

from __future__ import annotations

import logging
import time
from typing import Any, Optional

from .frame import Frame, FrameCipher, ROLE_ACTIVE, looks_like_frame
from .transport import Transport, TransportBusy

log = logging.getLogger("clipstream")

# Characters: the largest frame, of 64 MiB, has 85.3 Mi. Someone may have copied more.
MAX_TEXT = 90 * 1024 * 1024


class FrameLink:
    def __init__(self, transport: Transport, role: int,
                 cipher: Optional[FrameCipher], io_timeout: float) -> None:
        self.transport = transport
        # One that isn't derived from `Transport` may not have it.
        self._same_slot: bool = getattr(transport, "same_slot", True)
        reads_part: bool = getattr(transport, "reads_part", False)
        self._how_much = (MAX_TEXT + 1,) if reads_part else ()  # to ask for
        self._role = role
        self._name = "active" if role == ROLE_ACTIVE else "passive"  # in the log
        self._cipher = cipher
        self._io_timeout = io_timeout
        self._slot_text: Optional[str] = None  # last text known to be on the clipboard
        self._seen_token: object = object()
        self._failing: dict[str, float] = {}   # operation -> time of first failure
        self._clobbered = False
        self._copied_at: Optional[float] = None
        self.took = 0.0       # seconds that the last `read` needed
        self.undecodable = 0  # frames seen that we can't read: other password?

    @property
    def copied_at(self) -> Optional[float]:
        """Since when the clipboard has held the same thing that isn't a frame. None if it
        doesn't, or can't be used now: perhaps the program it comes from hangs, and then
        only another write helps."""
        return None if self._failing else self._copied_at

    def read(self, force: bool = False) -> Optional[Frame]:
        """The peer's frame if the clipboard holds one we haven't seen.
        ``force`` looks at the text even if the change counter stands still."""
        start = time.monotonic()
        try:
            return self._read(force)
        finally:
            self.took = time.monotonic() - start

    def _read(self, force: bool) -> Optional[Frame]:
        ok, tok = self._io("token")
        if not ok or (tok is not None and tok == self._seen_token and not force):
            return None
        ok, text = self._io("read", *self._how_much)
        if not ok or text is None:
            return None  # token not recorded: we'll look again next time
        self._seen_token = tok
        if len(text) > MAX_TEXT:
            text = ""  # it can't be a frame, however it starts
        if text == self._slot_text:
            return None
        self._slot_text = text
        f = Frame.unpack(text, self._cipher)
        if f is None:
            if looks_like_frame(text):
                self.undecodable += 1
                self._copied_at = None
            else:
                self._clobbered = True
                self._copied_at = time.monotonic()
            return None
        self._copied_at = None
        if f.src == self._role:
            return None
        log.debug("%s READ  %s", self._name, f)
        return f

    def write(self, f: Frame) -> bool:
        """Put ``f`` on the clipboard -> False if that is busy."""
        text = f.pack(self._cipher)
        ok, _ = self._io("write", text)
        if not ok:
            return False
        log.debug("%s WROTE %s", self._name, f)
        if not self._same_slot:
            return True  # what we read next may still be the same, or a new frame
        self._slot_text = text
        self._copied_at = None
        # If the peer wrote between our write and this token() call its frame is
        # masked. That is repaired by the forced read before any retransmission.
        ok, tok = self._io("token")
        if ok:
            self._seen_token = tok
        return True

    def take_clobbered(self) -> bool:
        """True if foreign text has replaced a frame since the last call."""
        was, self._clobbered = self._clobbered, False
        return was

    def _io(self, name: str, *args: str | int) -> tuple[bool, Any]:
        """Run a transport operation -> (ok, value). A busy clipboard is
        tolerated until it has been unusable for ``io_timeout``."""
        try:
            value = getattr(self.transport, name)(*args)
        except TransportBusy as e:
            now = time.monotonic()
            log.debug("%s BUSY  %s: %s", self._name, name, e)
            if now - self._failing.setdefault(name, now) > self._io_timeout:
                raise
            return False, None
        self._failing.pop(name, None)
        return True, value
