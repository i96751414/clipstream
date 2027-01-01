"""The dependency rules from CLAUDE.md, enforced on the import statements."""
import ast
import glob
import os
import sys

from _util import main

PACKAGE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                       "clipstream")

# module -> clipstream modules it may import. A new module must be added here.
ALLOWED = {
    "util": set(),
    "encoding": {"transport"},
    "frame": {"encoding"},
    "secure": set(),
    "transport": set(),
    "segment": {"frame"},
    "buffers": {"segment", "sizing"},
    "sizing": set(),
    "timer": set(),
    "pacing": set(),
    "protocol": {"buffers", "frame", "pacing", "sizing", "timer", "util"},
    "link": {"encoding", "frame", "transport"},
    "stream": {"buffers", "frame", "link", "pacing", "protocol", "secure", "segment",
               "sizing", "timer", "transport", "util"},
    "command": set(),
    "clipboard": {"command", "transport", "wayland"},
    "wayland": {"transport"},
    "via": {"command", "encoding", "transport", "util"},
    "transfer": {"stream", "util"},
    "pipe": {"stream"},
    "mux": {"pacing", "stream", "util"},
    "socks": set(),
    "forward": {"mux", "socks", "stream"},
    "console": set(),
    "bootstrap": set(),
    "cli": {"__init__", "bootstrap", "clipboard", "console", "forward", "pipe", "stream",
            "transfer", "transport", "via"},
    "__init__": {"clipboard", "mux", "stream", "transport", "via"},
    "__main__": {"cli"},
}

# Violations still to be fixed. Only ever remove entries.
KNOWN: set[tuple[str, str]] = set()


def _imports(path):
    """-> (clipstream modules, top-level names of other modules) imported."""
    with open(path, encoding="utf-8") as fh:
        tree = ast.parse(fh.read())
    ours, others = set(), set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.level:
            ours |= ({node.module.split(".")[0]} if node.module
                     else {a.name if os.path.exists(os.path.join(PACKAGE, f"{a.name}.py"))
                           else "__init__" for a in node.names})
            continue
        if isinstance(node, ast.ImportFrom):
            names = [node.module]
        elif isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        else:
            continue
        for name in names:
            top, _, rest = name.partition(".")
            if top == "clipstream":
                ours.add(rest.split(".")[0] or "__init__")
            else:
                others.add(top)
    return ours, others


MODULES = {os.path.basename(p)[:-3]: _imports(p)
           for p in glob.glob(os.path.join(PACKAGE, "*.py"))}


def test_every_module_has_a_layer():
    assert set(MODULES) == set(ALLOWED), set(MODULES) ^ set(ALLOWED)


def test_dependencies_point_inwards():
    found = {(mod, dep) for mod, (ours, _) in MODULES.items()
             for dep in ours - ALLOWED.get(mod, set())}
    assert not found - KNOWN, f"forbidden imports: {sorted(found - KNOWN)}"
    assert not KNOWN - found, f"fixed, so remove from KNOWN: {sorted(KNOWN - found)}"


def test_runtime_is_stdlib_only():
    for mod, (_, others) in MODULES.items():
        extra = others - sys.stdlib_module_names
        assert not extra, f"{mod} imports third-party modules: {sorted(extra)}"


if __name__ == "__main__":
    main(globals())
