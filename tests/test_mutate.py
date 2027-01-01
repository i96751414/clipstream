"""What tools/mutate.py takes for changed code: all that it leaves out goes unchecked."""
import os
import subprocess
import sys

from _util import main

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                "tools"))
import mutate
from mutate import changed_statements, functions

OLD = """\
def wait(self, pred, timeout=5.0, *rest):
    # until then
    self.left = None
    if pred():
        return timeout
    return self.left
"""


def _changed(*replacements):
    new = OLD
    for old, text in replacements:
        assert old in new
        new = new.replace(old, text)
    return changed_statements(OLD, new)


def test_annotations_comments_and_line_breaks_are_no_change():
    assert not _changed()
    assert not _changed(
        ("(self, pred, timeout=5.0, *rest):",
         "(self, pred: Callable[[], object],\n"
         "         timeout: Optional[float] = 5.0, *rest: int) -> dict[str, int]:"),
        ("# until then", "# until it is\n    # true"),
        ("self.left = None", "self.left: Optional[int] = None  # seconds"))


def test_changed_code_is_found_next_to_annotations():
    # The default, on the second line of three
    assert _changed(("(self, pred, timeout=5.0, *rest):",
                     "(self, pred: object,\n         timeout: float = 6.0,\n"
                     "         *rest: int) -> int:")) == {1, 2, 3}
    assert _changed(("self.left = None", "self.left: int = 0")) == {3}
    assert _changed(("if pred():", "if not pred():  # why")) == {4}
    assert _changed(("pred, timeout=5.0", "timeout=5.0, pred=None")) == {1}


def test_new_and_moved_code_is_found():
    assert _changed(("    if pred():", "    self.n += 1\n    if pred():")) == {4}
    assert _changed(("    return self.left", "        return self.left")) == {6}
    assert _changed(("        return timeout\n    return self.left",
                     "        return self.left\n    return timeout")) >= {5, 6}
    assert changed_statements("", OLD) == {1, 3, 4, 5, 6}


def test_a_function_is_found_with_its_decorators():
    # The lines that a mutant replaces: one too many or too few and it is another program
    assert functions(
        "N = 1\n"
        "def f():\n"
        "    def inner(): pass\n"
        "    return inner\n"
        "class A:\n"
        "    n = 1\n"
        "    @property\n"
        "    @cache\n"
        "    def f(self):\n"
        "        return 1\n") == {"x_f": (2, 4), "x\u01c1A\u01c1f": (7, 10)}


def test_parts_are_judged_together():
    """A small one may have a single mutant, which makes no difference."""
    def total(*parts):
        p = subprocess.run([sys.executable, mutate.__file__, "--total", *parts],
                           capture_output=True, text=True)
        return p.returncode, p.stdout.split(" mutants")[0]

    assert total("0/1", "4/4", "0/0", "4/5") == (0, "8 of 10")
    assert total("0/1", "4/4", "0/0", "3/5") == (1, "7 of 10")
    assert total("0/0", "0/0") == (0, "0 of 0")           # nothing has changed
    for wrong in ("", "5/4", "Traceback"):                # a part that came to no result
        assert total("4/4", wrong)[0] == 2


if __name__ == "__main__":
    main(globals())
