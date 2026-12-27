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


class FileBackend(Backend):
    name = "file"

    def read(self):
        while STALLED and os.path.exists(STALLED):
            time.sleep(0.05)
        try:
            with open(PATH) as fh:
                return fh.read()
        except FileNotFoundError:
            return None
        except PermissionError as e:  # Windows, while the peer replaces it
            raise TransportBusy(str(e)) from None

    def write(self, text):
        tmp = f"{PATH}.{os.getpid()}"
        with open(tmp, "w") as fh:
            fh.write(text)
        try:
            os.replace(tmp, PATH)
        except PermissionError as e:  # Windows, while the peer reads it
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
