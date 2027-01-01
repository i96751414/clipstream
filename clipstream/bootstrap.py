"""Copies of clipstream for where it can't be installed with pip.

* :func:`script`: a single Python script as text, to paste on another machine. It runs
  the package from memory, and writes nothing.
* :func:`install`: a folder that Python can run, which starts a little faster.

Both take the same arguments as the ``clipstream`` command, and can make more scripts.
Only the script also has the command ``install``: other copies are files already.
"""

from __future__ import annotations

import base64
import hashlib
import io
import os
import shutil
import textwrap
import zipfile
from importlib import resources

# Has to parse in any Python, to be able to say that it is too old. The data comes last,
# so that a script which has been cut short never runs.
_TEMPLATE = '''\
# clipstream (https://github.com/i96751414/clipstream) as a single script.
# Copyright (c) 2026 i96751414. MIT License, see LICENSE there.
# Save it under any name and run it with Python: python NAME.py --help
import os, sys

if sys.version_info < (3, 11, 4):
    sys.exit("clipstream needs Python 3.11.4 or newer, not " + sys.version.split()[0])

# Whatever this script is called, such as copy.py, it must not be imported instead of a
# module of that name, so don't look in its folder. If that is Python's own, as it may be
# with the embeddable one for Windows, there are modules we need: look there last.
here = os.path.realpath(__file__)
folder = os.path.dirname(here)
sys.path.sort(key=lambda p: os.path.realpath(p) == folder)
if folder != os.path.dirname(os.path.realpath(sys.executable)):
    sys.path[:] = [p for p in sys.path if os.path.realpath(p) != folder]

import base64, hashlib, importlib.abc, importlib.util, io, zipfile

try:
    import bz2
except ImportError:
    sys.exit("this Python was built without bz2, which this script needs: use another one")


class Package(importlib.abc.ExecutionLoader):
    """Imports clipstream from a zip in memory."""

    def __init__(self, data):
        self.zip = zipfile.ZipFile(io.BytesIO(data))

    def find_spec(self, name, path=None, target=None):
        if self.entry(name) in self.zip.namelist():
            return importlib.util.spec_from_loader(name, self)

    def entry(self, name):
        return name.replace(".", "/") + ("/__init__.py" if self.is_package(name) else ".py")

    def is_package(self, name):
        return name == "clipstream"

    def get_source(self, name):
        return self.zip.read(self.entry(name)).decode("utf-8")

    def get_filename(self, name):  # for tracebacks
        return os.path.join(here, *self.entry(name).split("/"))

    def get_resource_reader(self, name):  # for making more copies
        return self

    def files(self):
        return zipfile.Path(self.zip, "clipstream/")


def run(sha256, data):
    try:
        data = base64.b64decode(data)
    except ValueError:
        data = b""
    if hashlib.sha256(data).hexdigest() != sha256:
        sys.exit("this script is damaged: copy it again")
    sys.meta_path.insert(0, Package(bz2.decompress(data)))
    from clipstream.cli import main
    sys.exit(main(pasted=True))


run("%s", """
%s
""")
'''


_MAIN = b"""\
import sys
from clipstream.cli import main
sys.exit(main())
"""


def script() -> str:
    """-> the text of the script. ASCII only."""
    try:
        import bz2  # only here, as a Python that was built from source may not have it
    except ImportError:
        raise RuntimeError("this Python was built without bz2, which the script needs") from None
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        for name, content in _sources().items():
            # With a fixed date and system, so that the text only depends on the source
            # and on the version of bz2.
            info = zipfile.ZipInfo(f"clipstream/{name}")
            info.create_system = 3
            z.writestr(info, content)
    data = bz2.compress(out.getvalue())  # a fifth smaller than with zlib
    text = textwrap.fill(base64.b64encode(data).decode("ascii"), 76)
    return _TEMPLATE % (hashlib.sha256(data).hexdigest(), text)


def install(folder: str) -> None:
    """Make ``folder``, which must not exist, to run as ``python folder``."""
    os.makedirs(folder)
    try:
        os.mkdir(os.path.join(folder, "clipstream"))
        for name, content in _sources().items():
            _write(os.path.join(folder, "clipstream", name), content)
        # Last, as Python doesn't run a folder without it.
        _write(os.path.join(folder, "__main__.py"), _MAIN)
    except BaseException:
        shutil.rmtree(folder, ignore_errors=True)
        raise


def _write(path: str, content: bytes) -> None:
    with open(path, "wb") as fh:
        fh.write(content)


def _sources() -> dict[str, bytes]:
    """The files of the running package, wherever it was imported from."""
    files = [f for f in resources.files("clipstream").iterdir() if f.name.endswith(".py")]
    return {f.name: f.read_bytes() for f in sorted(files, key=lambda f: f.name)}
