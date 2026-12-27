"""How often the code may silence the gates. Each of these needs a good reason, next to it."""
import glob
import os

from _util import main

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# comment -> number in `clipstream/` and the workflows. Fix the finding instead of raising one.
ALLOWED = {
    "noqa": 4,                # three threads that pass any error on, and tar.extractall
    "ruff:": 0,
    "type: ignore": 7,        # tarfile's internals, and Windows' part of ctypes
    "mypy:": 0,
    "pragma: no cover": 0,
    "pragma: no mutate": 0,
    "zizmor:": 0,
}


def test_no_new_suppressions():
    source = ""
    paths = [path for kind in ("clipstream/*.py", ".github/*.yml", ".github/workflows/*.yml")
             for path in glob.glob(os.path.join(ROOT, kind))]
    assert len(paths) > 20
    for path in paths:
        with open(path, encoding="utf-8") as fh:
            source += fh.read()
    found = {comment: source.count("# " + comment) for comment in ALLOWED}
    assert found == ALLOWED, f"if there are fewer now, lower ALLOWED: {found}"


if __name__ == "__main__":
    main(globals())
