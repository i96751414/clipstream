---
name: protocol-change
description: Checklist for changing clipstream's wire format or protocol engine safely. Use for any change to frame.py, secure.py, or the handshake, ACK, retransmission, flow control, close or reset logic (protocol.py, buffers.py, timer.py, link.py, segment.py, stream.py).
---

# Protocol change

Both ends may run different versions, frames get lost at any point, and old frames
resurface. Work through this in order.

1. **State the change**: which invariant in `CLAUDE.md` it touches and why it still holds.
   If one no longer holds, stop and ask the user.
2. **Compatibility.** Can an unchanged peer misread the new frames, or the other way round?
   That includes any change to the header, flag meanings, compression or key derivation.
   Nothing has been released yet, so the version stays at 1 until then: only say in the pull
   request that both sides need the same commit. After the first release, bump `VERSION` and
   `MAGIC` in `frame.py` and `TAG` in `encoding.py` together, and `__version__`: mixed versions
   must fail with the "different password or version?" hint, not hang.
3. **Walk the failures** for each new or changed frame. What happens if it is
   - lost, or overwritten by the peer or a human before it is read?
   - delivered twice, or seen again much later (`tx`, `session`)?
   - left on the clipboard by an earlier run?
   - the last one before either side exits or is killed?
4. **Write the tests first**, in `tests/test_protocol.py`, using `Slot` (loss, latency, no
   change counter), `Synced` (two clipboards with a delay) and `one_way`. Decisions of the
   state machine can be tested without threads or sleeps in `tests/test_engine.py`. Cover
   `tokens=False` if reads or polling changed. Check that the new test fails without the
   change.
5. **Check the threading**: no clipboard access, compression or encoding under the lock,
   and only the engine thread touches the transport.
6. **Look for flakiness**: run `python3 tests/test_protocol.py` five times. A test that
   fails once is a bug until explained. Never fix it by only raising a timeout.
7. **Run the `perf-check` skill.** More writes or reads per transfer is a regression.
8. **Update** the layout in the docstrings of `frame.py` and `encoding.py`, and `docs/protocol.md`.
