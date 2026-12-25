"""clipstream as a single Python file, to paste where it can't be installed.

The file holds the package as a zip, which Python can import from, and takes the same
arguments as the ``clipstream`` command. It can make another copy of itself.
"""

from __future__ import annotations

import base64
import hashlib
import io
import textwrap
import zipfile
from importlib import resources

# Has to parse in any Python, to be able to say that it is too old. The data comes last,
# so that a file which has been cut short never runs.
_TEMPLATE = '''\
# clipstream (https://github.com/i96751414/clipstream) as a single file.
# Save it under any name and run it with Python: python NAME.py --help
import os, sys

# Whatever this file is called, such as copy.py, it must not be imported instead of a
# module of that name.
here = os.path.dirname(os.path.realpath(__file__))
sys.path[:] = [p for p in sys.path if os.path.realpath(p) != here]

import base64, hashlib, tempfile


def run(sha256, data):
    if sys.version_info < (3, 11, 4):
        sys.exit("clipstream needs Python 3.11.4 or newer, not " + sys.version.split()[0])
    try:
        data = base64.b64decode(data)
    except ValueError:
        data = b""
    if hashlib.sha256(data).hexdigest() != sha256:
        sys.exit("this file is damaged: copy it again")
    with tempfile.TemporaryDirectory(prefix="clipstream_") as folder:
        path = os.path.join(folder, "clipstream.zip")
        with open(path, "wb") as f:
            f.write(data)
        sys.path.insert(0, path)
        from clipstream.cli import main
        sys.exit(main())


run("%s", """
%s
""")
'''


def script() -> str:
    """-> the text of the file. ASCII only."""
    data = _package()
    text = textwrap.fill(base64.b64encode(data).decode("ascii"), 76)
    return _TEMPLATE % (hashlib.sha256(data).hexdigest(), text)


def _package() -> bytes:
    """The running package, wherever it was imported from, as a zip."""
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        for f in sorted(resources.files("clipstream").iterdir(), key=lambda f: f.name):
            if f.name.endswith(".py"):
                # With a fixed date and system, so that copies can be compared.
                info = zipfile.ZipInfo(f"clipstream/{f.name}")
                info.create_system = 3
                z.writestr(info, f.read_bytes(), zipfile.ZIP_DEFLATED, 9)
    return out.getvalue()
