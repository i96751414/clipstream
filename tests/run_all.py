"""Run all test files in parallel: python tests/run_all.py"""
import glob
import os
import subprocess
import sys

here = os.path.dirname(os.path.abspath(__file__))
procs = [(os.path.basename(p), subprocess.Popen(
            [sys.executable, p], stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True))
         for p in sorted(glob.glob(os.path.join(here, "test_*.py")))]
bad = 0
for name, p in procs:
    out, _ = p.communicate()
    bad += p.returncode != 0
    print(f"== {name}: {'FAILED' if p.returncode else 'passed'}\n{out}")
sys.exit(1 if bad else 0)
