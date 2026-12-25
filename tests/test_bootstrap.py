"""`clipstream bootstrap`: the file it makes, pasted somewhere without clipstream."""
import ast
import io
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from unittest import mock

from _util import main, raises

from clipstream import bootstrap, cli
from clipstream.clipboard import Backend
from clipstream.transport import TransportBusy, TransportError

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class Pasted:
    """The file, alone in a folder. Its temporary files go to ``self.tmp``."""

    def __init__(self, text, name="clip.py", newline="\n"):
        self.dir, self.tmp = tempfile.mkdtemp(), tempfile.mkdtemp()
        self.path = os.path.join(self.dir, name)
        with open(self.path, "w", newline=newline, encoding="ascii") as fh:
            fh.write(text)

    def run(self, *args):
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        env.update(TMPDIR=self.tmp, TEMP=self.tmp, TMP=self.tmp)
        p = subprocess.run([sys.executable, self.path, *args], cwd=self.dir, env=env,
                           capture_output=True, text=True, timeout=30)
        assert os.listdir(self.tmp) == [], "left temporary files"
        return p


def test_pasted_file_is_the_whole_tool():
    text = bootstrap.script()
    # Also with the line ends of Windows, and under the names of modules it needs.
    for name, newline in (("clip.py", "\n"), ("clipstream.py", "\r\n"),
                          ("copy.py", "\n"), ("tempfile.py", "\n")):
        f = Pasted(text, name, newline)
        p = f.run("--help")
        assert p.returncode == 0 and "{send,recv,pipe,bootstrap}" in p.stdout, p
        p = f.run("send", "nope")
        assert p.returncode == 1 and "nope" in p.stderr, p  # passes on the exit status
        p = f.run("bootstrap", "--print")
        assert (p.returncode, p.stdout) == (0, text), p.stderr  # can make another


def test_copies_the_package_that_runs():
    """Wherever that is, and not one that happens to be in the current folder."""
    ours, other = tempfile.mkdtemp(), tempfile.mkdtemp()
    for root in (ours, other):
        shutil.copytree(os.path.join(ROOT, "clipstream"), os.path.join(root, "clipstream"),
                        ignore=shutil.ignore_patterns("__pycache__"))
    with open(os.path.join(other, "clipstream", "__init__.py"), "a") as fh:
        fh.write("# another version\n")
    # As the installed command does it, and from a local copy.
    entry_point = "import sys; sys.path[0] = sys.argv.pop(1); " \
                  "from clipstream.cli import main; sys.exit(main())"
    made = [subprocess.run([sys.executable, *cmd, "bootstrap", "--print"], cwd=cwd,
                           capture_output=True, text=True, check=True, timeout=30).stdout
            for cmd, cwd in ((["-c", entry_point, ours], other),
                             (["-m", "clipstream"], ours), (["-m", "clipstream"], other))]
    assert made[0] == made[1] == bootstrap.script()
    assert made[2] != made[1]


def test_incomplete_file_never_runs():
    text = bootstrap.script()
    for end in (1, 2, 3, 4, 5, 100, 20_000):
        p = Pasted(text[:-1][:-end]).run("--help")
        assert p.returncode == 1 and "SyntaxError" in p.stderr, (end, p)


def test_damaged_file_never_runs():
    text = bootstrap.script()
    for lost in (1, 4, 77):  # 77: a whole line. 1 is not even valid base64.
        p = Pasted(text[:-1000] + text[-1000 + lost:]).run("--help")
        assert p.returncode == 1 and "damaged" in p.stderr, p


def test_old_python_is_told_so():
    with open(os.path.join(ROOT, "pyproject.toml"), "rb") as fh:
        needed = tomllib.load(fh)["project"]["requires-python"].removeprefix(">=")
    code = bootstrap.script()
    ast.parse(code, feature_version=(3, 4))  # not a syntax error there
    with mock.patch.object(sys, "version_info", (3, 11, 3)):
        assert needed in str(raises(SystemExit, exec, code,
                                    {"__file__": "clip.py"}))


def test_text_is_easy_to_paste():
    text = bootstrap.script()
    assert re.fullmatch(r"[\n -~]*", text)
    assert max(map(len, text.splitlines())) < 100
    assert len(text) < 100_000  # the limit of the Windows Cloud Clipboard


def test_copies_can_be_compared():
    with zipfile.ZipFile(io.BytesIO(bootstrap._package())) as z:
        assert {(i.date_time, i.create_system) for i in z.infolist()} == \
            {((1980, 1, 1, 0, 0, 0), 3)}


def run_cli(backend, *args):
    out = io.StringIO()
    with (mock.patch.object(cli, "get_backend", backend),
          mock.patch.object(sys, "stdout", out), mock.patch.object(sys, "stderr", out)):
        return cli.main(["bootstrap", *args]), out.getvalue()


def test_goes_to_the_clipboard_unless_printed():
    written = []

    class Clipboard(Backend):
        def write(self, text):
            written.append(text)

    code, out = run_cli(Clipboard)
    assert code == 0 and "paste" in out
    assert written == [bootstrap.script()]
    assert run_cli(Clipboard, "--print") == (0, written[0])
    assert len(written) == 1


def test_busy_clipboard_is_tried_again():
    tries = []

    class Busy(Backend):
        def write(self, text):
            tries.append(text)
            if len(tries) < 3:
                raise TransportBusy("busy")

    class AlwaysBusy(Backend):
        def write(self, text):
            raise TransportBusy("busy")

    assert run_cli(Busy)[0] == 0 and len(tries) == 3
    with mock.patch.object(cli, "BUSY_TIMEOUT", 0.1):
        code, out = run_cli(AlwaysBusy)
    assert code == 1 and "error: busy" in out and "copied" not in out


def test_missing_clipboard_is_reported():
    def none():
        raise TransportError("no clipboard helper found")

    code, out = run_cli(none)
    assert code == 1 and "error: no clipboard helper found" in out
    assert run_cli(none, "--print")[0] == 0  # doesn't need one


if __name__ == "__main__":
    main(globals())
