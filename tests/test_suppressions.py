"""How often the code may silence the gates. Each of these needs a good reason, next to it."""
import glob
import os

from _util import main

PACKAGE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                       "clipstream")

# comment -> number in `clipstream/`. Fix the finding instead of raising one.
ALLOWED = {
    "noqa": 4,                # three threads that pass any error on, and tar.extractall
    "ruff:": 0,
    "type: ignore": 7,        # tarfile's internals, and Windows' part of ctypes
    "mypy:": 0,
    "pragma: no cover": 0,
    "pragma: no mutate": 0,
}


def test_no_new_suppressions():
    source = ""
    for path in glob.glob(os.path.join(PACKAGE, "*.py")):
        with open(path, encoding="utf-8") as fh:
            source += fh.read()
    found = {comment: source.count("# " + comment) for comment in ALLOWED}
    assert found == ALLOWED, f"if there are fewer now, lower ALLOWED: {found}"


if __name__ == "__main__":
    main(globals())
