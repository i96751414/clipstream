"""The gates that take seconds, all at once: python tools/check.py

Exits with 1 if one fails, and shows the output of only those. Mutation testing takes
minutes and is separate: see mutate.py.
"""
import concurrent.futures
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.path.join(ROOT, ".venv", "Scripts" if os.name == "nt" else "bin")


def tool(name: str) -> str:
    """The project's own copy, or else the one on PATH, as in CI."""
    path = shutil.which(name, path=BIN) or shutil.which(name)
    if path is None:
        sys.exit(f"{name} is not installed: see Setup in docs/development.md")
    return path


def failures(*commands: list[str], **env: str) -> str:
    """Run the commands until one fails -> what that has printed"""
    for command in commands:
        p = subprocess.run(command, cwd=ROOT, env={**os.environ, **env}, text=True,
                           errors="replace", stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if p.returncode:
            return p.stdout or f"exit code {p.returncode}"
    return ""


def main() -> int:
    ruff, mypy, coverage = tool("ruff"), tool("mypy"), tool("coverage")
    zizmor, python = tool("zizmor"), tool("python")
    with tempfile.TemporaryDirectory(prefix="clipstream_check_") as tmp:
        gates = {
            "ruff": lambda: failures([ruff, "check", "--output-format", "concise", "."]),
            # One after the other, as they share a cache.
            "mypy": lambda: failures([mypy], [mypy, "--platform", "win32"]),
            "zizmor": lambda: failures([zizmor, "--offline", "--quiet", ".github"]),
            "generated tests": lambda: failures([python, os.path.join("tests", "generated.py")]),
            "tests and coverage": lambda: failures(
                [coverage, "run", os.path.join("tests", "run_all.py")],
                [coverage, "combine", "--quiet"], [coverage, "report"],
                COVERAGE_FILE=os.path.join(tmp, "coverage")),
        }
        with concurrent.futures.ThreadPoolExecutor() as pool:
            results = dict(zip(gates, pool.map(lambda gate: gate(), gates.values()), strict=True))
    for name, output in results.items():
        print(f"== {name}: {'FAILED' if output else 'passed'}")
        # Of the tests, only what failed: each file starts with such a line.
        for part in output.split("\n== "):
            if part and ": passed\n" not in part.partition("\n")[0] + "\n":
                print(*(line for line in part.splitlines() if not line.startswith("ok  ")),
                      sep="\n")
    return int(any(results.values()))


if __name__ == "__main__":
    sys.exit(main())
