"""When to hold a frame back for a moment: what `Protocol` has learned about its peer, its
own app and other programs that use the clipboard. And when to look less often for one.

Like `RetransmitTimer`, these have no clock and know nothing of the state of the connection."""

from __future__ import annotations

import math
from typing import Optional

REPLY_WAIT = 0.01            # hold back an ACK this long for the app's answer,
REPLY_SHARE = 1 / 4          # but only for this part of a round trip, as that is what it saves,
MORE = 0.002                 # and only this long after a part of the answer, for the next one
FREE_REWRITES = 8            # of replaced frames at once, if the peer stays silent
FIRST_PAUSE = 0.01           # before the next one. Then it doubles each time
STUCK = 3.0                  # losses alone rarely delay a frame this long, if a round trip
                             # is much shorter. A hung read of the clipboard does: it is
                             # only given up after 5 s
PROMPT = 3                   # so many such frames in a row that arrived in time mean that
                             # the next one that doesn't was just lost
CALM = 2.0                   # look as often as ever until it has been quiet this long
CALM_SHARE = 20              # then pause for this part of the time it has been quiet,
MAX_MAX_POLL = 2.0           # and no longer than this. Beyond, the peer could take us for a
                             # clipboard that hangs, see `STUCK`


class AckDelay:
    """Whether to hold back the ACK of a segment, as the app may answer it at once and one
    frame can carry both.

    It does if it did so the last two times, and completely: if a part comes later, as when
    a shell echoes a command before its output, it does better if the ACK goes first. Then
    all of the answer fits in the next frame. With the first part in this one, the rest would
    have to wait for a round trip. (Twice, because of the one that gets such an answer: it
    replies to every other frame, the last part.)

    There is one for the connection, and one for each stream of a `Mux`: with a single one for
    all of them, those that answer and those that only listen would hide each other."""

    def __init__(self) -> None:
        self._accepted_at: Optional[float] = None  # when the newest segment came
        self._queued_at = -math.inf  # when the app last added data to send
        self._replies = 2            # segments in a row that the app answered completely
                                     # within REPLY_WAIT
        self._took = 0.0             # seconds that it needed for that, lately
        self._until = 0.0

    def data_queued(self, now: float) -> None:
        self._queued_at = now

    def segment_accepted(self, now: float, last: bool) -> None:
        """``last``: the peer's stream has ended, so the app may end ours as well."""
        if self._accepted_at is not None:  # how was it the last time?
            took = self._queued_at - self._accepted_at
            if took < 0 and now - self._accepted_at <= REPLY_WAIT and not last:
                return  # this is more of the same, and the app may still answer all of it
            answered = 0 <= took <= REPLY_WAIT
            self._replies = self._replies + 1 if answered else 0
            self._took = max(took, self._took / 2) if answered else 0.0
        self._accepted_at = now
        self._until = now + REPLY_WAIT if self._replies >= 2 or last else 0.0

    def took(self, now: float) -> float:
        """Seconds since the newest segment, for an app that answers now."""
        return now - self._accepted_at if self._accepted_at is not None else 0.0

    def skip(self) -> None:
        """Don't wait this time."""
        self._until = 0.0

    def connected(self, now: float) -> None:
        """The end of the handshake can go with the first data: most apps that connect have
        something to send."""
        self._until = now + REPLY_WAIT

    @property
    def until(self) -> float:
        """When to send the ACK. Soon after the app has answered, but not before it usually has
        all of its answer."""
        start = self._accepted_at or 0.0
        if self._queued_at < start:
            return self._until
        return min(self._until, max(self._queued_at + MORE, start + self._took))

    def left(self, now: float) -> float:
        return max(0.0, self.until - now)

    def longest(self, now: float) -> float:
        """What `left` would be for an app that answers."""
        return max(0.0, self._accepted_at + REPLY_WAIT - now) if self._accepted_at else 0.0


def worthwhile(wait: float, srtt: Optional[float]) -> float:
    """As much of ``wait``, for an answer to go with an ACK, as makes sense on this link. Through
    a file, a frame of its own costs less than what an app may need to answer."""
    return wait if srtt is None else min(wait, REPLY_SHARE * srtt)


class RewriteLimit:
    """When to write a frame again that other content has replaced. At once, but not all the
    time if a program does that to every frame and the peer doesn't answer any more: then
    with growing pauses, up to ``longest``."""

    def __init__(self, longest: float) -> None:
        self.longest = longest
        self.replaced = False        # and we are still waiting for an answer
        self._count = 0              # written because of that, since the peer's last frame
        self._not_before = 0.0       # don't write only because of that

    def due(self, now: float) -> bool:
        return self.replaced and now >= self._not_before

    def frame_built(self, now: float) -> None:
        if self.replaced:
            self.replaced = False
            self._count += 1
            extra = self._count - FREE_REWRITES
            if extra >= 0:
                self._not_before = now + min(FIRST_PAUSE * 2 ** min(extra, 30), self.longest)

    def peer_heard(self) -> None:
        self._count, self._not_before = 0, 0.0


class FrameSpacing:
    """How far apart to keep our frames. On some links, reading one hangs for seconds if
    another replaces it meanwhile: with RDP, the text is only fetched when a program asks for
    it. ``pause`` is 0 until that seems to have happened."""

    def __init__(self) -> None:
        self.pause = 0.0
        self.prompt = 0              # hasty frames in a row that didn't get stuck
        self._hasty_tx = 0           # one with data that replaced another too soon,
        self._hasty_at = 0.0         # and when; not read yet

    def hasty_frame(self, tx: int, now: float) -> None:
        """Frame number ``tx``, with data, replaces one that the peer may be reading."""
        if not self._hasty_tx:
            self._hasty_tx, self._hasty_at = tx, now

    def not_written(self, tx: int) -> None:
        if self._hasty_tx == tx:
            self._hasty_tx = 0

    def peer_heard(self, echo: int, srtt: float, now: float) -> None:
        """The peer has read our frame number ``echo``."""
        if not 0 < self._hasty_tx <= echo:
            return
        stuck = now - self._hasty_at > max(STUCK, 4 * srtt)
        if stuck and self.prompt < PROMPT:
            # Half a round trip is enough if both directions take as long. Don't let the
            # pause follow srtt: that includes the peer's pauses, and its follow ours.
            self.pause = min(self.pause + srtt / 2, srtt)
        self.prompt = 0 if stuck else self.prompt + 1
        self._hasty_tx = 0


def adaptive_poll(poll: float, longest: float, quiet: float) -> float:
    """How long to wait before looking for a frame again, if nothing has happened for
    ``quiet`` seconds: ``poll``, and later more and more, up to ``longest``."""
    if quiet < CALM:
        return poll
    return max(poll, min(quiet / CALM_SHARE, longest))
