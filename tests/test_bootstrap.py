"""`clipstream bootstrap`: the text it makes, pasted somewhere without clipstream."""
import ast
import bz2
import io
import os
import re
import shutil
import signal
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
    """The text in a file, alone in a folder."""

    def __init__(self, text, name="clip.py", newline="\n"):
        self.dir, self.name = tempfile.mkdtemp(), name
        with open(self.path(name), "w", newline=newline, encoding="ascii") as fh:
            fh.write(text)

    def path(self, name):
        return os.path.join(self.dir, name)

    def files(self):
        return set(os.listdir(self.dir)) - {self.name}

    def python(self, *args, **more_env):
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"} | more_env
        return subprocess.run([sys.executable, *args], cwd=self.dir, env=env,
                              capture_output=True, text=True, timeout=30)

    def run(self, *args):
        return self.python(self.name, *args)


def failed(p, why):
    return p.returncode == 1 and why in p.stderr and "Traceback" not in p.stderr


def check_is_the_whole_tool(python, text, commands="{send,recv,pipe,forward,bootstrap}"):
    """``python`` runs a copy with the given arguments; ``text`` is what it was made of."""
    p = python("--help")
    assert p.returncode == 0 and commands in p.stdout, p
    assert failed(python("send", "nope"), "nope")  # passes on the exit status
    p = python("bootstrap", "--print")
    assert (p.returncode, p.stdout) == (0, text), p.stderr  # can make another


def test_script_is_the_whole_tool():
    text = bootstrap.script()
    # Also with the line ends of Windows, and under the names of modules it needs, or
    # that Python has on some platforms only.
    for name, newline in (("clip.py", "\n"), ("clipstream.py", "\r\n"),
                          ("copy.py", "\n"), ("zipfile.py", "\n"),
                          ("msvcrt.py", "\n"), ("fcntl.py", "\n")):
        f = Pasted(text, name, newline)
        check_is_the_whole_tool(f.run, text, "{send,recv,pipe,forward,bootstrap,install}")
        assert f.files() == set()  # it writes nothing


def test_script_shows_where_an_error_is():
    f = Pasted(bootstrap.script())
    p = f.python("-c", "import runpy, sys; sys.argv = ['clip.py', '--help']\n"
                       "try: runpy.run_path('clip.py')\n"
                       "except SystemExit: pass\n"
                       "from clipstream import frame; frame.Frame.unpack(5)")
    where = os.path.join("clip.py", "clipstream", "frame.py")
    assert where in p.stderr and "in unpack" in p.stderr, p


def test_script_uses_its_own_package():
    text = bootstrap.script()
    other = tempfile.mkdtemp()
    os.mkdir(os.path.join(other, "clipstream"))
    with open(os.path.join(other, "clipstream", "__init__.py"), "w") as fh:
        fh.write("raise SystemExit('another version')")
    f = Pasted(text)
    assert "another" in f.python("-c", "import clipstream", PYTHONPATH=other).stderr
    p = f.python(f.name, "bootstrap", "--print", PYTHONPATH=other)
    assert (p.returncode, p.stdout) == (0, text), p


def test_modules_of_a_python_in_the_same_folder_are_found():
    """The embeddable Python for Windows has its own modules in one folder."""
    f = Pasted(bootstrap.script())
    with open(f.path("only_here.py"), "w") as fh:
        fh.write("print('found')")
    p = f.python("-c", "import os, runpy, sys; sys.argv = ['clip.py', '--help']\n"
                       "sys.executable = os.path.abspath('python')\n"
                       "try: runpy.run_path('clip.py')\n"
                       "except SystemExit: pass\n"
                       "import only_here; print(sys.path.index('') == len(sys.path) - 1)")
    assert p.stdout.endswith("found\nTrue\n"), p


def test_install():
    text = bootstrap.script()
    f = Pasted(text)
    folder = os.path.join("new", "my tool")
    p = f.run("install", folder)
    assert p.returncode == 0 and f'python "{folder}"' in p.stderr, p
    check_is_the_whole_tool(lambda *args: f.python(folder, *args), text)


def test_only_the_script_can_install():
    f = Pasted(bootstrap.script())
    assert f.run("install", "folder").returncode == 0
    for copy in (["folder"], ["-m", "clipstream"]):
        p = f.python(*copy, "install", "other", PYTHONPATH=ROOT)
        assert p.returncode == 2 and "invalid choice: 'install'" in p.stderr, p
    assert f.files() == {"folder"}


def test_install_never_touches_what_exists():
    f = Pasted(bootstrap.script())
    os.mkdir(f.path("mine"))
    with open(f.path("mine/file"), "w") as fh:
        fh.write("precious")
    for path in ("mine", "mine/file", f.name):
        assert failed(f.run("install", path), "error:"), path
    with open(f.path("mine/file")) as fh:
        assert fh.read() == "precious"
    assert os.listdir(f.path("mine")) == ["file"]


def test_failed_install_leaves_nothing():
    folder = os.path.join(tempfile.mkdtemp(), "new")
    write, written = bootstrap._write, []

    def full(path, content):
        if len(written) == 5:
            raise OSError("disk full")
        written.append(path)
        write(path, content)

    with mock.patch.object(bootstrap, "_write", full):
        raises(OSError, bootstrap.install, folder)
    assert len(written) == 5 and not os.path.exists(folder)


def test_folder_can_only_run_once_complete():
    written = []
    with mock.patch.object(bootstrap, "_write", lambda path, _: written.append(path)):
        bootstrap.install(os.path.join(tempfile.mkdtemp(), "new"))
    assert os.path.basename(written[-1]) == "__main__.py" and len(written) > 10


def test_stopped_install_leaves_nothing():
    if sys.platform == "win32":
        return  # nothing to catch: a process is ended without notice
    for sig in (signal.SIGTERM, signal.SIGHUP):
        folder = os.path.join(tempfile.mkdtemp(), "new")
        # Many short pauses, as a signal that comes just before one doesn't end it.
        code = ("import sys, time; from clipstream import bootstrap, cli\n"
                "def write(*_):\n"
                "    print('writing', flush=True)\n"
                "    for _ in range(200): time.sleep(0.1)\n"
                "bootstrap._write = write\n"
                "sys.exit(cli.main(['install', sys.argv[1]], pasted=True))")
        p = subprocess.Popen([sys.executable, "-c", code, folder], cwd=ROOT, text=True,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        p.stdout.readline()
        assert os.path.exists(folder)
        p.send_signal(sig)
        _, err = p.communicate(timeout=10)
        assert p.returncode == 130 and "interrupted" in err, err
        assert not os.path.exists(folder)


def test_failed_print_is_reported_once():
    if not os.path.exists("/dev/full"):
        return  # Linux only
    f = Pasted(bootstrap.script())
    with open("/dev/full", "w") as full:
        p = subprocess.run([sys.executable, f.path(f.name), "bootstrap", "--print"],
                           stdout=full, stderr=subprocess.PIPE, text=True, timeout=30)
    assert p.returncode == 1 and len(p.stderr.splitlines()) == 1, p
    assert "error: " in p.stderr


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


def test_incomplete_script_never_runs():
    text = bootstrap.script()
    for end in (1, 2, 3, 4, 5, 100, 20_000):
        p = Pasted(text[:-1][:-end]).run("--help")
        assert p.returncode == 1 and "SyntaxError" in p.stderr, (end, p)


def test_damaged_script_never_runs():
    text = bootstrap.script()
    for lost in (1, 4, 77):  # 77: a whole line. 1 is not even valid base64.
        assert failed(Pasted(text[:-1000] + text[-1000 + lost:]).run("--help"), "damaged")


def test_old_python_is_told_so():
    with open(os.path.join(ROOT, "pyproject.toml"), "rb") as fh:
        needed = tomllib.load(fh)["project"]["requires-python"].removeprefix(">=")
    code = bootstrap.script()
    ast.parse(code, feature_version=(3, 4))  # not a syntax error there
    with mock.patch.object(sys, "version_info", (3, 11, 3)):
        assert needed in str(raises(SystemExit, exec, code,
                                    {"__file__": "clip.py"}))


def test_python_without_bz2():
    """One that was built from source, where its headers were missing. Only the script needs it."""
    blocked = "import runpy, sys; sys.modules['_bz2'] = None; sys.argv = sys.argv[1:]; "
    p = Pasted(bootstrap.script())
    assert failed(p.python("-c", blocked + "runpy.run_path('clip.py', run_name='__main__')",
                           "clip.py", "--help"), "without bz2")
    cli_code = blocked + "runpy.run_module('clipstream', run_name='__main__')"
    helped = p.python("-c", cli_code, "clipstream", "--help", PYTHONPATH=ROOT)
    assert helped.returncode == 0 and "usage" in helped.stdout, helped.stderr
    assert failed(p.python("-c", cli_code, "clipstream", "bootstrap", "--print", PYTHONPATH=ROOT),
                  "without bz2")


def test_text_is_easy_to_paste():
    text = bootstrap.script()
    assert re.fullmatch(r"[\n -~]*", text)
    assert max(map(len, text.splitlines())) < 100
    assert len(text) < 100_000  # the limit of the Windows Cloud Clipboard


def test_text_does_not_depend_on_when_and_where():
    """Apart from the version of bz2."""
    made = []
    with mock.patch.object(bz2, "compress", lambda data: made.append(data) or b""):
        bootstrap.script()
    with zipfile.ZipFile(io.BytesIO(made[0])) as z:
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
    assert written == [bootstrap.script().encode()]
    assert run_cli(Clipboard, "--print") == (0, written[0].decode())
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
