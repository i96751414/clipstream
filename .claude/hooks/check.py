"""Stop hook: Claude isn't done while tools/check.py fails.

Exit code 2 hands the output back to Claude. Runs only if a file that matters differs from
when it last ran, so most turns cost nothing. If Claude stops again without a change to
any, it gets through, as it then has something to tell the user."""
import hashlib
import os
import subprocess
import sys

root = os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd()


def git(*args):
    return subprocess.run(["git", *args], cwd=root, check=True, stdout=subprocess.PIPE,
                          text=True).stdout


def state():
    """A hash of the Python files, the workflows and the configuration, committed or not."""
    h = hashlib.sha256()
    for path in sorted(set(git("ls-files", "-co", "--exclude-standard", "-z",
                               "*.py", "pyproject.toml", ".github").split("\0")) - {""}):
        try:
            with open(os.path.join(root, path), "rb") as fh:
                content = hashlib.sha256(fh.read()).hexdigest()
        except FileNotFoundError:
            content = "deleted"
        h.update(f"{path}\0{content}\n".encode())
    return h.hexdigest()


# In the git directory, so that each worktree has its own.
seen_path = os.path.join(root, git("rev-parse", "--git-path", "clipstream-checked").strip())
now = state()
try:
    with open(seen_path, encoding="utf-8") as fh:
        if fh.read() == now:
            sys.exit(0)
except FileNotFoundError:
    pass

r = subprocess.run([sys.executable, os.path.join(root, "tools", "check.py")], cwd=root,
                   capture_output=True, text=True)
with open(seen_path, "w", encoding="utf-8") as fh:
    fh.write(now)
if r.returncode:
    print("tools/check.py fails. Fix the cause; don't weaken a test or a gate.\n"
          + (r.stdout + r.stderr)[-8000:], file=sys.stderr)
    sys.exit(2)
