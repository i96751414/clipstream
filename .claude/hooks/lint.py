"""PostToolUse hook: lint the Python file Claude just edited.

Exit code 2 hands the findings back to Claude. Without ruff it does nothing;
CI runs the same check."""
import json
import os
import shutil
import subprocess
import sys

root = os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd()
path = json.load(sys.stdin).get("tool_input", {}).get("file_path", "")
inside = os.path.realpath(path).startswith(os.path.realpath(root) + os.sep)
if not (path.endswith(".py") and inside and os.path.exists(path)):
    sys.exit(0)

ruff = shutil.which("ruff", path=os.path.join(root, ".venv", "bin")) or shutil.which("ruff")
if ruff is None:
    sys.exit(0)

# F401: an import is often added just before the code that uses it.
r = subprocess.run([ruff, "check", "--quiet", "--output-format", "concise",
                    "--extend-ignore", "F401", path],
                   cwd=root, capture_output=True, text=True)
if r.returncode:
    print(r.stdout + r.stderr, file=sys.stderr)
    sys.exit(2)
