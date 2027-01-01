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
SPACE = 0.03                 # between our frames, at most, as long as no read has hung
CALM = 2.0                   # look as often as ever until it has been quiet this long
CALM_SHARE = 20              # then pause for this part of the time it has been quiet,
MAX_MAX_POLL = 2.0           # and no longer than this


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
    it. Only the one that reads can tell, so it says so in its frames until the other has got
    one, and then both leave more time.

    At first they leave as long as they wait between two looks, ``poll``: a peer that waits as
    long may only now be reading the last frame."""

    def __init__(self, poll: float) -> None:
        self.pause = min(poll, SPACE)
        self.telling = False         # the peer doesn't know yet of a read that hung here
        self._told = 0               # our first frame that says so, if there is one
        self._heard = False          # the peer's last frame said so

    def read_hung(self, trip: Optional[float], most: float) -> None:
        """``trip``: the usual round trip, if it is known. ``most``: what it can't be over."""
        if not self.telling:  # or it is the same again
            self.telling = True
            self._widen(trip, most)

    def told(self, tx: int) -> None:
        """Our frame number ``tx`` says so."""
        if not self._told:
            self._told = tx

    def peer_heard(self, echo: int, hung: bool, trip: Optional[float], most: float) -> None:
        """A frame came that answers our frame number ``echo``. ``hung`` if it says that
        one of ours got stuck."""
        if 0 < self._told <= echo:
            self.telling, self._told = False, 0
        if hung and not self._heard:
            self._widen(trip, most)
        self._heard = hung

    def _widen(self, trip: Optional[float], most: float) -> None:
        # Half a round trip is enough if both directions take as long. Don't let the pause
        # follow the round trip: that includes the peer's pauses, and its follow ours.
        step = self.pause if trip is None else trip / 2
        self.pause = min(self.pause + step, max(self.pause, most))


def adaptive_poll(poll: float, longest: float, quiet: float) -> float:
    """How long to wait before looking for a frame again, if nothing has happened for
    ``quiet`` seconds: ``poll``, and later more and more, up to ``longest``."""
    if quiet < CALM:
        return poll
    return max(poll, min(quiet / CALM_SHARE, longest))
