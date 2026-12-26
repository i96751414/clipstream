"""Run all test files in parallel: python tests/run_all.py"""
import concurrent.futures
import glob
import os
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))


def run(path):
    # Not a pipe, as that stays open while a process that a failed test has left runs.
    with tempfile.TemporaryFile("w+", errors="replace") as out:
        # It ends by itself, even if a test hangs: see `main` in _util.py
        code = subprocess.run([sys.executable, path], stdout=out,
                              stderr=subprocess.STDOUT).returncode
        out.seek(0)
        return os.path.basename(path), code, out.read()


bad = 0
# All at once made CI's macOS machines, with 3 processors, stop responding for good.
with concurrent.futures.ThreadPoolExecutor(os.cpu_count()) as pool:
    for name, code, output in pool.map(run, sorted(glob.glob(os.path.join(here, "test_*.py")))):
        bad += code != 0
        print(f"== {name}: {'FAILED' if code else 'passed'}\n{output}", flush=True)
sys.exit(1 if bad else 0)
