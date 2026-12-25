"""What the command line's log handler puts on standard error."""
import contextlib
import io
import logging
import sys

from _util import main

from clipstream.console import ConsoleHandler


class Terminal(io.StringIO):
    def isatty(self):
        return True

    def lines(self):
        """What is left to see, one string per line."""
        shown = []
        for line in self.getvalue().split("\n"):
            cells = []
            for part in line.split("\r"):
                cells[:len(part)] = part
            shown.append("".join(cells).rstrip())
        return shown


class Lost(io.StringIO):
    def write(self, _):
        raise BrokenPipeError


def _logger():
    log = logging.Logger("test")  # not registered, so each test has its own
    log.addHandler(ConsoleHandler())
    return log


def _progress(log, text):
    log.info(text, extra={"progress": True})


def test_progress_is_redrawn_in_place():
    log, err = _logger(), Terminal()
    with contextlib.redirect_stderr(err):
        log.info("connected")
        _progress(log, "sent: 1000.0 KiB")
        _progress(log, "sent: 1.0 MiB")
        assert err.lines() == ["connected", "sent: 1.0 MiB"]
        err.write("^C")
        log.debug("frame")
        _progress(log, "sent: 2.0 MiB")
        log.info("done")
        log.info("bye")
    assert err.lines() == ["connected", "frame", "done", "bye", ""]


def test_no_progress_outside_a_terminal():
    log, err = _logger(), io.StringIO()
    with contextlib.redirect_stderr(err):
        _progress(log, "sent: 1.0 MiB")
        log.info("done")
    assert err.getvalue() == "done\n"


def test_messages_never_go_to_stdout():
    log, out = _logger(), io.StringIO()
    for err in (None, Lost()):
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            log.error("one")
            log.error("two")
            assert sys.stderr is None
    assert out.getvalue() == ""


if __name__ == "__main__":
    main(globals())
