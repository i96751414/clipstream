"""Do the tests notice when changed code is wrong? .venv/bin/python tools/mutate.py

Makes small errors ("mutants") in the code of `clipstream/` that differs from a base
commit, one at a time, and runs the tests of that module against each. Exits with 1 if
too many go unnoticed: then the tests run that code, or not even that, but don't check
what it does.

mutmut makes the errors. Each is tested in a copy of the project of its own. Not on
Windows, for lack of process groups.
"""
import argparse
import ast
import concurrent.futures
import contextlib
import difflib
import io
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import tokenize

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MIN_CAUGHT = 0.8  # some mutants change nothing that matters, such as a wait of 0.01 s

# module -> the tests that have to notice, the fastest first: the next only run if those
# before them don't.
ENGINE = ["frame", "engine", "stream", "protocol"]
TESTS = {
    "encoding": ["encoding", "frame", "engine"],
    "frame": ENGINE,
    "secure": ["frame", "stream"],
    "buffers": ENGINE,
    "link": [*ENGINE, "via"],
    "pacing": ENGINE,
    "protocol": ENGINE,
    "segment": ENGINE,
    "sizing": ENGINE,
    "stream": ENGINE,
    "timer": ENGINE,
    "transport": ENGINE,
    "command": ["command", "clipboard", "via"],
    "util": ["util"],
    "clipboard": ["clipboard", "wayland"],
    "wayland": ["wayland"],
    "via": ["via"],
    "console": ["console"],
    "transfer": ["transfer"],
    "pipe": ["pipe"],
    "mux": ["mux"],
    "socks": ["forward"],
    "forward": ["forward"],
    "bootstrap": ["bootstrap"],
    "cli": ["options", "work", "bootstrap", "cli", "via"],
}
SKIPPED = {"__init__", "__main__"}  # they have no functions

CONFIG = """
[tool.mutmut]
source_paths = ["clipstream"]
disable_mutation_types = ["string"]
"""


# -- what has changed ------------------------------------------------------------
def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, check=True, stdout=subprocess.PIPE,
                          text=True).stdout


def statements(source: str) -> list[tuple[str, int, int]]:
    """-> (code, first line, last line) of each statement, or the head of one that has a
    body. The code leaves out comments, annotations and how it is spread over lines."""
    notes = [((note.lineno, note.col_offset), (note.end_lineno, note.end_col_offset))
             for node in ast.walk(ast.parse(source))
             for note in (getattr(node, "annotation", None), getattr(node, "returns", None))
             if note is not None]
    starts = {start for start, _ in notes}
    found, words, first = [], [], (0, 0)
    for tok in tokenize.generate_tokens(io.StringIO(source).readline):
        if tok.type in (tokenize.COMMENT, tokenize.NL, tokenize.INDENT, tokenize.DEDENT):
            continue
        if tok.type == tokenize.NEWLINE:
            found.append((" " * first[1] + " ".join(words), first[0], tok.start[0]))
            words = []
            continue
        if tok.start in starts:
            words.pop()  # the colon or arrow before it
        if any(start <= tok.start < end for start, end in notes):
            continue
        if not words:
            first = tok.start
        words.append(tok.string)
    return found


def changed_statements(old: str, new: str) -> set[int]:
    """-> numbers of the lines of all statements in ``new`` that aren't in ``old``"""
    before, after = statements(old), statements(new)
    match = difflib.SequenceMatcher(None, [s[0] for s in before], [s[0] for s in after],
                                    autojunk=False)
    return {line for kind, _, _, start, end in match.get_opcodes() if kind != "equal"
            for _, first, last in after[start:end] for line in range(first, last + 1)}


def changed_lines(base: str) -> dict[str, set[int]]:
    """-> {module: numbers of the lines that are new or do something else since ``base``}"""
    found: dict[str, set[int]] = {}
    lines: set[int] = set()
    for line in git("diff", "-U0", "--no-ext-diff", base, "--", "clipstream").splitlines():
        if m := re.match(r"\+\+\+ b/clipstream/(\w+)\.py$", line):
            lines = found.setdefault(m[1], set())
        elif m := re.match(r"@@ -\S+ \+(\d+)(?:,(\d+))? @@", line):
            lines.update(range(int(m[1]), int(m[1]) + int(m[2] or 1)))
    there = set(git("ls-tree", "--name-only", base, "clipstream/").splitlines())
    for module in found:
        path = f"clipstream/{module}.py"
        if path in there:
            with open(os.path.join(ROOT, path), encoding="utf-8") as fh:
                found[module] &= changed_statements(git("show", f"{base}:{path}"), fh.read())
    for path in git("ls-files", "-o", "--exclude-standard", "clipstream/*.py").splitlines():
        with open(os.path.join(ROOT, path), encoding="utf-8") as fh:
            found[os.path.basename(path)[:-3]] = set(range(1, len(fh.readlines()) + 1))
    return found


# -- the mutants -----------------------------------------------------------------
class Mutant:
    def __init__(self, module: str, line: int, before: str, source: str) -> None:
        self.module, self.line, self.source = module, line, source  # of the whole module
        diff = difflib.unified_diff(before.splitlines(), source.splitlines(), n=0, lineterm="")
        self.change = [text for text in list(diff)[2:] if text[0] in "+-"]


def functions(source: str) -> dict[str, tuple[int, int]]:
    """-> {name as mutmut writes it: (first line, last line)}, with the decorators"""
    found = {}
    for node in ast.parse(source).body:
        inside = node.body if isinstance(node, ast.ClassDef) else [node]
        prefix = f"x\u01c1{node.name}\u01c1" if isinstance(node, ast.ClassDef) else "x_"
        for f in inside:
            if isinstance(f, ast.FunctionDef):
                first = min([f.lineno, *(d.lineno for d in f.decorator_list)])
                found[prefix + f.name] = first, f.end_lineno
    return found


def make_mutants(module: str, lines: set[int]) -> list[Mutant]:
    """-> those that change one of the ``lines``"""
    from mutmut.mutation.file_mutation import mutate_file_contents
    path = f"clipstream/{module}.py"
    with open(path, encoding="utf-8") as fh:
        source = fh.read()
    # This has copies of each function, one for each mutant. Take them from there.
    mutated = mutate_file_contents(path, source)
    copies, original = mutated.code.splitlines(), source.splitlines()
    places = functions(source)

    def with_copy(name: str) -> str:
        """The source with a copy instead of the function itself."""
        span = mutated.line_span_by_function_name[name]
        function = name.partition("__mutmut_")[0]
        plain = function.removeprefix("x_").rpartition("\u01c1")[2]
        text = [line.replace(name, plain) for line in copies[span.start - 1:span.end]]
        while not text[0].strip() or text[0].lstrip().startswith("#"):
            del text[0]  # what is above the function
        first, last = places[function]
        return "\n".join([*original[:first - 1], *text, *original[last:]]) + "\n"

    found, checked = [], set()
    for name, span in mutated.source_span_by_mutant_name.items():
        if lines.isdisjoint(range(span.start_line, span.end_line + 1)):
            continue
        same = name.partition("__mutmut_")[0] + "__mutmut_orig"
        if same not in checked:
            if ast.dump(ast.parse(with_copy(same))) != ast.dump(ast.parse(source)):
                raise RuntimeError(f"can't put copies of {same} into {path}")
            checked.add(same)
        found.append(Mutant(module, span.start_line, source, with_copy(name)))
    return found


# -- the tests -------------------------------------------------------------------
class Tests:
    """Runs test files in processes of their own. They end at the first failure, with all
    that they have started: broken code may leave many busy threads behind."""

    def __init__(self) -> None:
        self.stopped = threading.Event()
        self.limits: dict[str, float] = {}  # test -> seconds

    def run(self, test: str, mutant: Mutant | None, limit: float) -> str:
        """-> "passed", "failed" or "too slow". Prints the output if there is no mutant."""
        with (tempfile.TemporaryDirectory(dir="..", ignore_cleanup_errors=True) as tmp,
              tempfile.TemporaryFile() as out):
            shutil.copytree(".", tmp, dirs_exist_ok=True)
            if mutant:
                with open(os.path.join(tmp, "clipstream", f"{mutant.module}.py"), "w",
                          encoding="utf-8") as fh:
                    fh.write(mutant.source)
            os.mkdir(os.path.join(tmp, "tmp"))
            p = subprocess.Popen(
                [sys.executable, os.path.join("tests", f"test_{test}.py")], cwd=tmp,
                stdout=out, stderr=subprocess.STDOUT, start_new_session=True,
                env={**os.environ, "TMPDIR": os.path.abspath(os.path.join(tmp, "tmp"))})
            end = time.monotonic() + limit
            try:
                while p.poll() is None:
                    if mutant and re.search(rb"^FAIL  ", self._read(out), re.M):
                        return "failed"
                    if time.monotonic() > end or self.stopped.wait(0.05):
                        return "too slow"
            finally:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(p.pid, signal.SIGKILL)
                p.wait()
            if p.returncode and not mutant:
                print(self._read(out).decode(errors="replace"), flush=True)
            return "failed" if p.returncode else "passed"

    @staticmethod
    def _read(out) -> bytes:
        # Without moving the position, which the process shares.
        return os.pread(out.fileno(), 10_000_000, 0)

    def try_without_mutant(self, test: str) -> bool:
        """They have to pass. Also finds out how long that takes."""
        start = time.monotonic()
        ok = self.run(test, None, 300) == "passed"
        self.limits[test] = 3 * (time.monotonic() - start) + 10
        return ok

    def try_mutant(self, mutant: Mutant) -> str:
        for test in TESTS[mutant.module]:
            result = self.run(test, mutant, self.limits[test])
            if result != "passed":
                return result
        return "passed"


def check(changed: dict[str, set[int]], workers: int) -> int:
    """Test the mutants of the ``changed`` lines, in the current directory: a copy."""
    with open("pyproject.toml", "a", encoding="utf-8") as fh:
        fh.write(CONFIG)
    mutants = [m for module, lines in changed.items() for m in make_mutants(module, lines)]
    if not mutants:
        print("Nothing in the changed code that can be mutated.")
        return 0
    print(f"{len(mutants)} mutants in {', '.join(sorted({m.module for m in mutants}))}",
          flush=True)

    tests = Tests()
    names = sorted({test for m in mutants for test in TESTS[m.module]})
    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        try:
            if not all(list(pool.map(tests.try_without_mutant, names))):
                print("The tests have to pass without a mutant first.")
                return 2
            results = list(pool.map(tests.try_mutant, mutants))
        except BaseException:
            tests.stopped.set()
            pool.shutdown(cancel_futures=True)
            raise

    for mutant, result in zip(mutants, results, strict=True):
        if result == "passed":
            print(f"\nclipstream/{mutant.module}.py:{mutant.line}: the tests don't notice",
                  *mutant.change, sep="\n  ")
    caught = 1 - results.count("passed") / len(results)
    print(f"\n{len(results) - results.count('passed')} of {len(results)} mutants caught: "
          f"{caught:.0%}, at least {MIN_CAUGHT:.0%} needed. "
          f"{results.count('too slow')} of them only took too long.")
    return int(caught < MIN_CAUGHT)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--against", default="origin/main", metavar="COMMIT",
                    help="mutate what differs from this commit (default: %(default)s)")
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 4,
                    help="mutants to test at the same time. With more, tests may only fail "
                         "because the machine is slow (default: %(default)s)")
    args = ap.parse_args()

    changed = {m: lines for m, lines in sorted(changed_lines(args.against).items())
               if lines and m not in SKIPPED}
    if unknown := set(changed) - set(TESTS):
        print(f"Add the tests of {', '.join(sorted(unknown))} to TESTS in {__file__}")
        return 2
    if not changed:
        print("No changed code to mutate.")
        return 0
    with tempfile.TemporaryDirectory(prefix="clipstream_mutate_",
                                     ignore_cleanup_errors=True) as tmp:
        work = os.path.join(tmp, "project")
        for path in git("ls-files", "-co", "--exclude-standard", "clipstream", "tests",
                        "pyproject.toml").splitlines():
            if os.path.exists(os.path.join(ROOT, path)):
                os.makedirs(os.path.dirname(os.path.join(work, path)), exist_ok=True)
                shutil.copy(os.path.join(ROOT, path), os.path.join(work, path))
        os.chdir(work)
        try:
            return check(changed, args.workers)
        finally:
            os.chdir(ROOT)


if __name__ == "__main__":
    sys.exit(main())
