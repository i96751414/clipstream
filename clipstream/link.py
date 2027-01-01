"""Frames over a :class:`Transport`: spots new ones, tolerates a busy clipboard.

Used by the engine thread only, without the connection's lock held."""

from __future__ import annotations

import logging
import time
from typing import Any, Optional

from .encoding import FOR, VERSION, version_of
from .frame import Frame, FrameCipher, ROLE_ACTIVE
from .transport import Holds, Transport, TransportBusy

log = logging.getLogger("clipstream")

# Bytes: the largest frame holds 64 MiB, a third more in base64. Someone may have copied more.
MAX_FRAME = 90 * 1024 * 1024
HUNG = 1.0  # seconds. A clipboard that is only in use by another program says so sooner


class FrameLink:
    def __init__(self, transport: Transport, role: int,
                 cipher: Optional[FrameCipher], io_timeout: float) -> None:
        self.transport = transport
        # One that isn't derived from `Transport` may not have these.
        self._encoding = FOR[getattr(transport, "holds", Holds.BYTES)]
        self._same_slot: bool = getattr(transport, "same_slot", True)
        self._role = role
        self.name = "active" if role == ROLE_ACTIVE else "passive"  # in the log
        self._cipher = cipher
        self._io_timeout = io_timeout
        self._held: Optional[bytes] = None  # last content known to be on the clipboard
        self._seen_token: object = object()
        self._failing: dict[str, float] = {}   # operation -> time of first failure
        self._clobbered = False
        self._copied_at: Optional[float] = None
        self.took = 0.0       # seconds that the last `read` needed
        self._used_at = 0.0   # when something was last read or written
        self.undecodable = ""  # why we couldn't read a frame that we have seen

    @property
    def copied_at(self) -> Optional[float]:
        """Since when the clipboard has held the same thing that isn't a frame. None if it
        doesn't, or can't be used now: perhaps the program it comes from hangs, and then
        only another write helps."""
        return None if self._failing else self._copied_at

    @property
    def hangs(self) -> bool:
        """True if the last `read` took long and failed. What is on the clipboard now can't be
        read: over RDP, a text that is too large for the link."""
        return "read" in self._failing and self.took > HUNG

    def looked(self, within: float) -> bool:
        """True if we have read or written something less than ``within`` seconds ago, and to
        find out if there is something new we would have to read it all again."""
        return self._seen_token is None and time.monotonic() - self._used_at < within

    def read(self, force: bool = False) -> Optional[Frame]:
        """The peer's frame if the clipboard holds one we haven't seen.
        ``force`` looks at the content even if the change counter stands still."""
        start = time.monotonic()
        try:
            return self._read(force)
        finally:
            self.took = time.monotonic() - start

    def _read(self, force: bool) -> Optional[Frame]:
        ok, tok = self._io("token")
        if not ok or (tok is not None and tok == self._seen_token and not force):
            return None
        ok, held = self._io("read", MAX_FRAME + 1)
        if not ok or held is None:
            return None  # token not recorded: we'll look again next time
        self._seen_token = tok
        self._used_at = time.monotonic()
        if len(held) > MAX_FRAME:
            held = b""  # it can't be a frame, however it starts
        if held == self._held:
            return None
        self._held = held
        f = Frame.unpack(held, self._cipher)
        if f is None:
            version = version_of(held)
            if version is not None:
                self.undecodable = self._why_undecodable(held, version)
                self._copied_at = None
            else:
                self._clobbered = True
                self._copied_at = time.monotonic()
            return None
        self._copied_at = None
        if f.src == self._role:
            return None
        log.debug("%s READ  %s", self.name, f)
        return f

    def _why_undecodable(self, held: bytes, version: int) -> str:
        if version != VERSION:
            return (f"it has version {version} of the protocol, and this side {VERSION}: "
                    "use the same version of clipstream on both")
        if self._cipher is None:
            return "does it use a password?"
        return "different password?" if Frame.unpack(held) is None else "it uses no password"

    def write(self, f: Frame) -> bool:
        """Put ``f`` on the clipboard -> False if that is busy."""
        data = f.pack(self._cipher, self._encoding)
        ok, _ = self._io("write", data)
        if not ok:
            return False
        log.debug("%s WROTE %s", self.name, f)
        self._used_at = time.monotonic()
        if not self._same_slot:
            return True  # what we read next may still be the same, or a new frame
        self._held = data
        self._copied_at = None
        # If the peer wrote between our write and this token() call its frame is
        # masked. That is repaired by the forced read before any retransmission.
        ok, tok = self._io("token")
        if ok:
            self._seen_token = tok
        return True

    def take_clobbered(self) -> bool:
        """True if foreign content has replaced a frame since the last call."""
        was, self._clobbered = self._clobbered, False
        return was

    def _io(self, name: str, *args: bytes | int) -> tuple[bool, Any]:
        """Run a transport operation -> (ok, value). A busy clipboard is
        tolerated until it has been unusable for ``io_timeout``, and so is an error of the
        system, such as too many open files."""
        try:
            value = getattr(self.transport, name)(*args)
        except (TransportBusy, OSError) as e:
            now = time.monotonic()
            log.debug("%s BUSY  %s: %s", self.name, name, e)
            if now - self._failing.setdefault(name, now) > self._io_timeout:
                raise
            return False, None
        self._failing.pop(name, None)
        return True, value
