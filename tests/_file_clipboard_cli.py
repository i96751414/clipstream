"""The real CLI, with a file ($CLIPSTREAM_TEST_CLIP) as the clipboard."""
import contextlib
import os
import signal
import sys
import tarfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# A shell may start background jobs with SIGINT ignored; undo that.
signal.signal(signal.SIGINT, signal.default_int_handler)
if sys.platform == "win32":  # the only one a test can send there
    signal.signal(signal.SIGBREAK, signal.default_int_handler)

import clipstream.cli as cli
import clipstream.transfer as transfer
from clipstream.clipboard import Backend, TransportBusy
from clipstream.stream import Connection

PATH = os.environ["CLIPSTREAM_TEST_CLIP"]
STALLED = os.environ.get("CLIPSTREAM_TEST_STALLED")  # while this exists, the clipboard hangs


def replace(tmp):
    """With the patience that `WindowsBackend` has if someone else uses the clipboard."""
    for _ in range(9):
        with contextlib.suppress(PermissionError):
            return os.replace(tmp, PATH)
        time.sleep(0.005)
    os.replace(tmp, PATH)


class FileBackend(Backend):
    name = "file"

    def read(self, n=None):
        while STALLED and os.path.exists(STALLED):
            time.sleep(0.05)
        try:
            with open(PATH, "rb") as fh:
                return fh.read(-1 if n is None else n)
        except FileNotFoundError:
            return None
        except PermissionError as e:  # Windows, while the peer replaces it
            raise TransportBusy(str(e)) from None

    def write(self, data):
        tmp = f"{PATH}.{os.getpid()}"
        try:
            with open(tmp, "wb") as fh:
                fh.write(data)
            replace(tmp)
        # Windows, while the peer reads it, or a virus scanner what an earlier try left
        except PermissionError as e:
            raise TransportBusy(str(e)) from None


wait = os.environ.get("CLIPSTREAM_TEST_CONNECT")
if wait:
    real = Connection.connect
    Connection.connect = lambda self, timeout: real(self, float(wait))
if os.environ.get("CLIPSTREAM_TEST_OLD_TAR"):
    with contextlib.suppress(AttributeError):
        del tarfile.LinkFallbackError
limit = os.environ.get("CLIPSTREAM_TEST_FOLDER_LIMIT")
if limit:
    transfer.MAX_FOLDERS = int(limit)
cli.get_backend = FileBackend
sys.exit(cli.main())
