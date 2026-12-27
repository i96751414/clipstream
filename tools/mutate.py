"""Do the tests notice when changed code is wrong? .venv/bin/python tools/mutate.py

Makes small errors ("mutants") in the lines of `clipstream/` that differ from a base
commit, one at a time, and runs the tests of that module against each. Exits with 1 if
too many go unnoticed: then the tests run that code, or not even that, but don't check
what it does. Works on a copy, with mutmut. Not on Windows, as that can't fork.
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MIN_CAUGHT = 0.8  # some mutants change nothing that matters, such as a wait of 0.01 s

# module -> the tests that have to notice. All of them run once before the first mutant.
ENGINE = ["engine", "frame", "stream", "protocol"]
TESTS = {
    "frame": ["frame", "engine"],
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
# Their tests run them in other processes, where mutmut can't see which test runs what.
SKIPPED = {"__init__", "__main__", "bootstrap", "cli"}

CONFIG = """
[tool.mutmut]
source_paths = {sources}
also_copy = ["clipstream"]
pytest_add_cli_args_test_selection = {tests}
pytest_add_cli_args_stats_run = ["-n", "auto"]
pytest_add_cli_args_clean_run = ["-n", "auto"]
disable_mutation_types = ["string"]
timeout_multiplier = 2.0
timeout_constant = 10.0
"""


def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, check=True, stdout=subprocess.PIPE,
                          text=True).stdout


def changed_lines(base: str) -> dict[str, set[int]]:
    """-> {module: numbers of the lines that are new or different since ``base``}"""
    found: dict[str, set[int]] = {}
    lines: set[int] = set()
    for line in git("diff", "-U0", "--no-ext-diff", base, "--", "clipstream").splitlines():
        if m := re.match(r"\+\+\+ b/clipstream/(\w+)\.py$", line):
            lines = found.setdefault(m[1], set())
        elif m := re.match(r"@@ -\S+ \+(\d+)(?:,(\d+))? @@", line):
            lines.update(range(int(m[1]), int(m[1]) + int(m[2] or 1)))
    for path in git("ls-files", "-o", "--exclude-standard", "clipstream/*.py").splitlines():
        with open(os.path.join(ROOT, path), encoding="utf-8") as fh:
            found[os.path.basename(path)[:-3]] = set(range(1, len(fh.readlines()) + 1))
    return found


def mutants(module: str, lines: set[int]) -> dict[str, int]:
    """-> {name of a mutant that changes one of the ``lines``: its first line}"""
    from mutmut.mutation.file_mutation import mutate_file_contents
    path = f"clipstream/{module}.py"
    with open(path, encoding="utf-8") as fh:
        spans = mutate_file_contents(path, fh.read()).source_span_by_mutant_name
    return {f"clipstream.{module}.{name}": span.start_line for name, span in spans.items()
            if not lines.isdisjoint(range(span.start_line, span.end_line + 1))}


def run(work: str, changed: dict[str, set[int]], workers: int) -> int:
    """Test the mutants of the ``changed`` lines in ``work``, a copy of the project."""
    tests = sorted({f"tests/test_{t}.py" for m in changed for t in TESTS[m]})
    with open("pyproject.toml", "a", encoding="utf-8") as fh:
        fh.write(CONFIG.format(sources=json.dumps([f"clipstream/{m}.py" for m in changed]),
                               tests=json.dumps(tests)))
    wanted = {name: (module, line) for module, lines in changed.items()
              for name, line in mutants(module, lines).items()}
    if not wanted:
        print("Nothing in the changed lines that can be mutated.")
        return 0
    print(f"{len(wanted)} mutants in {', '.join(changed)}", flush=True)

    os.mkdir("tmp")
    env = {**os.environ, "TMPDIR": os.path.join(work, "tmp")}
    mutmut = [sys.executable, "-W", "ignore", "-m", "mutmut"]
    p = subprocess.run([*mutmut, "run", "--max-children", str(workers), *wanted], env=env,
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    codes: dict[str, int | None] = {}
    for module in changed:
        meta = f"mutants/clipstream/{module}.py.meta"
        if os.path.exists(meta):
            with open(meta, encoding="utf-8") as fh:
                codes.update(json.load(fh)["exit_code_by_key"])
    untested = [name for name in wanted if codes.get(name) in (None, 2)]
    if p.returncode or untested:
        print(p.stdout[-5000:])
        print(f"mutmut failed, with {len(untested)} mutants left. Do the tests pass?")
        return 2

    # What mutmut calls these: survived, and no tests (5, 33). Any other code is a failure.
    missed = [name for name in wanted if codes[name] in (0, 5, 33)]
    for name in missed:
        module, line = wanted[name]
        how = "no error in the tests" if codes[name] == 0 else "not run by the tests"
        diff = subprocess.run([*mutmut, "show", name], env=env, stdout=subprocess.PIPE,
                              text=True).stdout
        changes = [s for s in diff.splitlines()
                   if s[:1] in "+-" and s[:3] not in ("+++", "---")]
        print(f"\nclipstream/{module}.py:{line}: {how}", *changes, sep="\n  ")
    caught = 1 - len(missed) / len(wanted)
    print(f"\n{len(wanted) - len(missed)} of {len(wanted)} mutants caught: {caught:.0%}, "
          f"at least {MIN_CAUGHT:.0%} needed")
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
        print("No changed lines to mutate.")
        return 0
    with tempfile.TemporaryDirectory(prefix="clipstream_mutate_") as tmp:
        work = os.path.join(os.path.realpath(tmp), "clipstream")
        for path in git("ls-files", "-co", "--exclude-standard", "clipstream", "tests",
                        "pyproject.toml").splitlines():
            if os.path.exists(os.path.join(ROOT, path)):
                os.makedirs(os.path.dirname(os.path.join(work, path)), exist_ok=True)
                shutil.copy(os.path.join(ROOT, path), os.path.join(work, path))
        os.chdir(work)
        try:
            return run(work, changed, args.workers)
        finally:
            os.chdir(ROOT)


if __name__ == "__main__":
    sys.exit(main())
