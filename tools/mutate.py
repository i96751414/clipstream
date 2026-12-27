"""Do the tests notice when changed code is wrong? .venv/bin/python tools/mutate.py

Makes small errors ("mutants") in the code of `clipstream/` that differs from a base
commit, one at a time, and runs the tests of that module against each. Exits with 1 if
too many go unnoticed: then the tests run that code, or not even that, but don't check
what it does.

mutmut makes the errors, in a copy of the project: it writes all of them into the module,
and an environment variable selects one. Not on Windows, for lack of process groups.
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
    "frame": ENGINE,
    "secure": ["frame", "stream"],
    "buffers": ENGINE,
    "link": ENGINE,
    "pacing": ENGINE,
    "protocol": ENGINE,
    "segment": ENGINE,
    "stream": ENGINE,
    "timer": ENGINE,
    "transport": ENGINE,
    "clipboard": ["clipboard"],
    "console": ["console"],
    "transfer": ["transfer"],
    "pipe": ["pipe"],
    "mux": ["mux"],
    "socks": ["forward"],
    "forward": ["forward"],
}
SKIPPED = {"__init__", "__main__", "bootstrap", "cli"}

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
    def __init__(self, module: str, name: str, line: int, change: list[str]) -> None:
        self.module, self.name, self.line, self.change = module, name, line, change


def make_mutants(module: str, lines: set[int]) -> list[Mutant]:
    """Put all mutants into the module -> those that change one of the ``lines``."""
    from mutmut.mutation.diff_apply import get_diff_for_mutant
    from mutmut.mutation.file_mutation import mutate_file_contents
    path = f"clipstream/{module}.py"
    with open(path, encoding="utf-8") as fh:
        mutated = mutate_file_contents(path, fh.read())
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(mutated.code)
    found = []
    for short, span in mutated.source_span_by_mutant_name.items():
        if not lines.isdisjoint(range(span.start_line, span.end_line + 1)):
            name = f"clipstream.{module}.{short}"
            diff = get_diff_for_mutant(name, source=mutated.code, path=path).splitlines()
            found.append(Mutant(module, name, span.start_line, [
                s for s in diff if s[:1] in ("+", "-") and s[:3] not in ("+++", "---")]))
    return found


# -- the tests -------------------------------------------------------------------
class Tests:
    """Runs test files in processes of their own. They end at the first failure, with all
    that they have started: broken code may leave many busy threads behind."""

    def __init__(self) -> None:
        self.stopped = threading.Event()
        self.limits: dict[str, float] = {}  # test -> seconds

    def run(self, test: str, mutant: str, limit: float) -> str:
        """-> "passed", "failed" or "too slow". Prints the output if there is no mutant."""
        with (tempfile.TemporaryDirectory(dir="tmp", ignore_cleanup_errors=True) as tmp,
              tempfile.TemporaryFile() as out):
            p = subprocess.Popen(
                [sys.executable, f"tests/test_{test}.py"], stdout=out,
                stderr=subprocess.STDOUT, start_new_session=True,
                env={**os.environ, "MUTANT_UNDER_TEST": mutant, "TMPDIR": os.path.abspath(tmp)})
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
        ok = self.run(test, "", 300) == "passed"
        self.limits[test] = 2 * (time.monotonic() - start) + 10
        return ok

    def try_mutant(self, mutant: Mutant) -> str:
        for test in TESTS[mutant.module]:
            result = self.run(test, mutant.name, self.limits[test])
            if result != "passed":
                return result
        return "passed"


def check(changed: dict[str, set[int]], workers: int) -> int:
    """Test the mutants of the ``changed`` lines, in the current directory: a copy."""
    with open("pyproject.toml", "a", encoding="utf-8") as fh:
        fh.write(CONFIG)
    os.mkdir("tmp")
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
    ap.add_argument("--workers", type=int, default=2 * (os.cpu_count() or 4),
                    help="mutants to test at the same time; most tests just wait "
                         "(default: %(default)s)")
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
        for path in git("ls-files", "-co", "--exclude-standard", "clipstream", "tests",
                        "pyproject.toml").splitlines():
            if os.path.exists(os.path.join(ROOT, path)):
                os.makedirs(os.path.dirname(os.path.join(tmp, path)), exist_ok=True)
                shutil.copy(os.path.join(ROOT, path), os.path.join(tmp, path))
        os.chdir(tmp)
        try:
            return check(changed, args.workers)
        finally:
            os.chdir(ROOT)


if __name__ == "__main__":
    sys.exit(main())
