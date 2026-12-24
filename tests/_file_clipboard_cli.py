"""The real CLI, with a file ($CLIPSTREAM_TEST_CLIP) as the clipboard."""
import os
import signal
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# A shell may start background jobs with SIGINT ignored; undo that.
signal.signal(signal.SIGINT, signal.default_int_handler)

import clipstream.cli as cli
from clipstream.clipboard import Backend
from clipstream.stream import Connection

PATH = os.environ["CLIPSTREAM_TEST_CLIP"]


class FileBackend(Backend):
    name = "file"

    def read(self):
        try:
            with open(PATH) as fh:
                return fh.read()
        except FileNotFoundError:
            return None

    def write(self, text):
        tmp = f"{PATH}.{os.getpid()}"
        with open(tmp, "w") as fh:
            fh.write(text)
        os.replace(tmp, PATH)


wait = os.environ.get("CLIPSTREAM_TEST_CONNECT")
if wait:
    real = Connection.connect
    Connection.connect = lambda self: real(self, float(wait))
cli.get_backend = FileBackend
sys.exit(cli.main())
