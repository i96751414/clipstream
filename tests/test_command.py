"""Running a command for so long, and taking so much of what it prints."""
import io
import os
import subprocess
import sys
import tempfile
import time
from unittest import mock

from _util import main, raises

from clipstream import command

WINDOWS = sys.platform == "win32"


def _python(code):
    return [sys.executable, "-c", "import os, subprocess, sys, time\n" + code]


def test_what_it_prints():
    for n, text in ((None, b"hello"), (6, b"hello"), (5, b"hello"), (2, b"he")):
        got = []
        code = command.run(_python("print('hello', end=''); sys.exit(3)"), command.into(got, n),
                           20, own_group=False, stdout=subprocess.PIPE)
        assert (code, got) == (3, [text])
    raises(OSError, command.run, ["/nonexistent"], command.into([], None), 20, own_group=False)


def test_what_it_is_given():
    data = b"x" * (1 << 20)                     # more than a pipe holds
    read = "sys.exit(len(sys.stdin.buffer.read()) != 1 << 20)"
    for code, status in ((read, 0), ("sys.exit(3)", 3)):  # it needn't read
        assert command.run(_python(code), command.feed(data), 20, own_group=False,
                           stdin=subprocess.PIPE) == status
    raises(subprocess.TimeoutExpired, command.run, _python("time.sleep(30)"),
           command.feed(data), 0.5, own_group=False, stdin=subprocess.PIPE)


def test_reading_from_a_source():
    asked = []

    class Source(io.BytesIO):
        def read(self, n=-1):
            asked.append(n)
            return super().read(n)
    with mock.patch.object(command, "PIECE", 10):
        for n in (0, 1, 5, 10, 11, 25, 30, 31, 99):
            asked.clear()
            assert command.read_from(Source(b"x" * 30), n) == b"x" * min(n, 30)
            assert all(0 < size <= 10 for size in asked) and sum(asked) <= n
        assert command.read_from(Source(b"x" * 30), None) == b"x" * 30


def test_only_the_start_of_a_lot():
    got, size = [], 1 << 25                     # not endless, or a mistake would fill the memory
    code = f"for _ in range({size} >> 16): sys.stdout.write('x' * 65536)"
    code = command.run(_python(code), command.into(got, 1000), 20, own_group=False,
                       stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    assert got == [b"x" * 1000] and code != 0


def test_command_that_takes_too_long():
    for code in ("time.sleep(30)", "os.close(1); time.sleep(30)"):  # it says nothing, or no more
        for own_group in (False, True):
            t0 = time.monotonic()
            raises(subprocess.TimeoutExpired, command.run, _python(code),
                   command.into([], None), 0.5, own_group=own_group, stdout=subprocess.PIPE)
            assert 0.4 < time.monotonic() - t0 < 5


def test_what_a_command_has_started():
    if WINDOWS:
        return  # there it goes on
    for own_group in (False, True):
        with tempfile.TemporaryDirectory() as folder:
            late, never = os.path.join(folder, "late"), os.path.join(folder, "never")
            child = f"import time; time.sleep(1.5); open({late!r}, 'w').close()"
            code = (f"subprocess.Popen([sys.executable, '-c', {child!r}]); time.sleep(1.5); "
                    f"open({never!r}, 'w').close()")
            raises(subprocess.TimeoutExpired, command.run, _python(code), lambda p: None, 0.8,
                   own_group=own_group)
            time.sleep(2)
            assert os.path.exists(late) != own_group and not os.path.exists(never)


if __name__ == "__main__":
    main(globals())
