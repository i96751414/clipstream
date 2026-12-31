"""The small helpers that any module may use."""
import threading
import time

from _util import main

from clipstream.util import printable, wait_until


def test_printable_text():
    for text, shown in (("", ""), ("a b\u00e9\u20ac", "a b\u00e9\u20ac"),
                        ("\x1b[31m\r\n\t\0", "?[31m????"), ("\u202eabc\ud800", "?abc?")):
        assert printable(text) == shown
    assert printable("no\nsuch\tkey", " ") == "no such key"


def test_printable_bytes():
    assert printable("\u20ac\n".encode()) == "\u20ac?"
    assert printable(b"\xff\xe2\x82") == "\ufffd\ufffd"  # not UTF-8, and cut in the middle


def test_wait_until():
    pieces = []

    class Noted(threading.Condition):
        def wait_for(self, pred, timeout=None):
            pieces.append(timeout)
            return super().wait_for(pred, timeout)
    cond, there = Noted(), []

    def arrive():
        with cond:
            there.append(1)
            cond.notify_all()
    with cond:
        for timeout in (0, -1, 0.4):            # the last is longer than one piece
            t0 = time.monotonic()
            assert not wait_until(cond, lambda: there, timeout)
            assert time.monotonic() - t0 >= timeout
            assert sum(pieces) < max(timeout, 0) + 0.1, pieces
            pieces.clear()
        threading.Timer(0.4, arrive).start()
        assert wait_until(cond, lambda: there, None)
        assert wait_until(cond, lambda: there, 0)   # though there is no time


def test_long_waits_come_in_pieces():
    """On Windows, Ctrl+C only gets through between them."""
    asked = []
    with (cond := threading.Condition()):
        for timeout in (None, 60):
            t0 = time.monotonic()
            assert wait_until(cond, lambda: asked.append(1) or len(asked) % 4 == 0, timeout)
            assert time.monotonic() - t0 < 5    # nobody has notified us


if __name__ == "__main__":
    main(globals())
