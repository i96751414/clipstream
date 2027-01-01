"""How much data to put in a frame: what a link takes, and what is fast there.

A round trip costs much the same for any frame, so a large one is better. But links have
limits, which nobody tells us: a text that is too long doesn't arrive at all. So start with a
size that most take, go back if nothing comes through, and try larger ones in a long transfer.

Like `RetransmitTimer`, this has no clock and knows nothing of the state of the connection."""

from __future__ import annotations

from typing import Optional

SMALL = 4096                 # bytes of a frame that arrives about as fast as an ACK
START = 256 * 1024
LARGEST = 4 * 1024 * 1024    # that we try by ourselves
PATIENCE = 10.0              # seconds of full frames before each try of a larger size. Over RDP,
                             # reading one that is too large hangs for 5 s: don't risk that in
                             # a transfer that may be over soon
SAMPLES = 2                  # full frames to judge a size by
GAIN = 1.2                   # so much faster a larger size has to be. Twice, if only the round
                             # trips count
MAX_TRIP = 2.0               # seconds for a frame and its answer, or the other direction and
                             # other streams of a `Mux` have to wait for too long
FULL = 0.75                  # of the size: then a frame says something about it
CHANGED = 6                  # so often in a row, a frame like those that used to arrive is lost
                             # twice: then the link takes less than before
NEW = 4 / 3                  # times the largest frame that arrived: one that may be too large


class FrameSize:
    """``now``: the most bytes of payload for the next frame. At first that is ``start``. It
    never gets over ``largest``, nor below ``smallest``, as a segment can't be divided."""

    def __init__(self, start: int, largest: int, smallest: int) -> None:
        self.now = start
        self.why = ""                # it changed
        self.try_after = PATIENCE
        self.works = SMALL           # the largest payload that is known to arrive
        self._lost = 0               # bytes of the last frame that didn't, unless it was to
                                     # try a larger size,
        self._losses = 0             # and how often that was so since one as large arrived
        self._failed = 0             # how often in a row a larger size was no faster
        self._start = start
        self._largest = largest      # worth trying
        self._smallest = smallest
        self._good = start           # the best size so far. Over it, we are trying a larger one
        self._rate = 0.0             # bytes per second with that
        self._took: list[float] = []  # seconds for each full frame since `now` changed
        self._busy = 0.0             # ... and for all of them since we tried a larger size
        self._last = 0, 0.0          # payload of the newest frame that wasn't small, and seconds

    def arrived(self, payload: int, took: Optional[float]) -> None:
        """A frame has been answered, after ``took`` seconds; None if it was written more than
        once, as then we can't tell."""
        if payload >= self._lost:    # less says nothing: the limit may be in between
            self._losses = 0
        self.works = max(self.works, payload)
        self._largest = max(self._largest, payload)  # we may have given up on it too early
        if took is not None and payload > SMALL:
            self._last = payload, took
        if self.now < self._good:    # even if it isn't full: one that compresses well never is
            self._change(min(2 * self.now, self._good), "frames arrive again")
        elif took is not None and payload >= FULL * self.now:
            self._busy += took
            self._took.append(took)
            if len(self._took) >= SAMPLES:
                self._judge(sum(self._took) / len(self._took))

    def hurry(self) -> None:
        """Something small had to wait for a frame. A large one is faster, but what comes after
        it waits longer, and that matters more: to who has asked for something, and to others
        that share the clipboard. So go back to the first size, and start over."""
        self._busy, self._failed = 0.0, 0
        if self.now > self._start:
            self._good = self._start
            self._change(self._start, "something small had to wait")

    def _judge(self, took: float) -> None:
        rate = self.now / took if took > 0 else float("inf")
        self._took.clear()
        if self.now > self._good:
            if rate < GAIN * self._rate or took > MAX_TRIP:
                if took > MAX_TRIP:
                    self._largest = self._good
                self._failed += 1    # that may have been by chance, so try again, but later
                self._change(self._good, "larger frames are no faster")
                return
            self._good, self._failed = self.now, 0
        self._rate = rate
        larger = min(2 * self.now, self._largest)
        patience = self.try_after * 2 ** self._failed
        if larger > self.now and self._busy >= patience and took <= MAX_TRIP / 2:
            self._busy = 0.0
            self._change(larger, "trying a larger size")

    def unanswered(self, payload: int, times: int) -> None:
        """A frame hasn't been answered in time, for so many times in a row."""
        if payload <= self._smallest:
            return
        if self.now > self._good and payload >= NEW * self.works:
            self._largest = self._good
            self._change(self._good, "the larger frame didn't arrive")
        elif times >= 2:             # once, it may just have been lost
            self._lost, self._losses = payload, self._losses + 1
            # If it is larger than all that arrived, the limit may be below it. Else the link may
            # have changed, but it is more likely to be chance. `now` may be less than what
            # failed, if something small had to wait meanwhile
            if self._losses >= (2 if payload > self.works else CHANGED):
                self._losses = 0
                self._good = self._largest = max(self._smallest, self.now // 2, payload // 2)
                self.works = min(self.works, self._good)
            self._change(self._smallest, "frames don't arrive")

    def _change(self, size: int, why: str) -> None:
        self.now, self.why = size, why
        self._took.clear()

    def patience(self, payload: int) -> float:
        """How many seconds to wait at least for an answer to a frame. `RetransmitTimer` knows
        only how long it took for those before, which may have been much smaller."""
        size, took = self._last
        if not size or payload < size / 2:
            return 0.0
        return 1.5 * took * max(1.0, min(payload / size, 2.0))
