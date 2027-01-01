"""When to repeat an unanswered frame, derived from measured round trips."""

from __future__ import annotations

import random
from typing import Optional


PROMPT = 0.3, 0.7            # least and longest first wait if the peer lingers for 1 s


class RetransmitTimer:
    """``base``: timeout until a round trip has been measured; ``cap``: upper
    bound for the backed-off timeout; ``poll``: clipboard poll interval."""

    def __init__(self, base: float, cap: float, poll: float) -> None:
        self._base = base
        self._min = min(base, 0.1)
        self._cap = cap
        self.poll = poll
        self._sent_at: dict[int, float] = {}  # tx -> time written
        self.srtt: Optional[float] = None     # smoothed round trip
        self._rttvar = 0.0
        self._from_handshake = True           # ... and nothing else has been measured
        self._backoff = 1.0
        self.wrote_at = 0.0      # when our last frame was written
        self._deadline = 0.0
        self.data_acked = False  # else only small handshake frames were measured

    def timeout(self) -> float:
        """The current timeout, before backoff."""
        if self.srtt is None:
            return self._base
        # Keep a margin even if round trips look steady: a needless rewrite of a
        # big frame costs far more than noticing a rare loss a little later.
        rto = self.srtt + max(4 * self._rttvar, self.srtt / 2, 2 * self.poll)
        if not self.data_acked:
            rto = max(rto, self._base)
        return min(max(rto, self._min), max(self._cap, 2 * self.srtt))

    @property
    def trip(self) -> Optional[float]:
        """The usual round trip. None until data has been answered: the handshake takes as long as
        the peer needs to start, and that is all a side that only receives ever measures."""
        return None if self._from_handshake else self.srtt

    def expired(self, now: float) -> bool:
        return now >= self._deadline

    def back_off(self) -> None:
        self._backoff *= 2

    def reset_backoff(self) -> None:
        self._backoff = 1.0

    def frame_sent(self, tx: int, now: float, prompt: bool = False,
                   at_least: float = 0.0) -> None:
        """Frame number ``tx`` has been written: restart the timer. ``prompt`` if the
        peer will not wait for long: then leave no margin for unsteady round trips.
        ``at_least`` is how long a frame of this size may take, if it is a large one."""
        self.wrote_at = now
        self._sent_at[tx] = now
        self._sent_at.pop(tx - 64, None)
        rto = max(self.timeout(), at_least)
        wait = min(rto * self._backoff, max(rto, self._cap))
        if prompt:
            # Still back off: the round trip may have become longer than we know, and
            # each copy may replace one that is on its way.
            shortest, longest = PROMPT
            first = min(max(1.5 * (self.srtt or 0.0), shortest), longest)
            wait = min(wait, first * self._backoff)
        # Jitter, so two waiting peers don't keep colliding.
        self._deadline = now + wait * random.uniform(1.0, 1.3)

    def read_hung(self) -> None:
        """Here or at the peer, so the answers to what was written until now took longer than
        they usually do."""
        self._sent_at.clear()

    def frame_answered(self, tx: int, now: float) -> None:
        """The peer just answered our frame number ``tx``."""
        if tx not in self._sent_at:
            return
        rtt = now - self._sent_at[tx]
        if self.srtt is None or self._from_handshake and self.data_acked:
            # Start over with the first data: with a password, the peer needed time for the
            # key during the handshake.
            self.srtt, self._rttvar = rtt, rtt / 2
            self._from_handshake = not self.data_acked
        else:
            self._rttvar += (abs(rtt - self.srtt) - self._rttvar) / 4
            self.srtt += (rtt - self.srtt) / 8

    def answer_pending(self, now: float) -> bool:
        """True if our last frame is too recent for the peer to have seen it."""
        return self.srtt is not None and now - self.wrote_at < self.srtt
