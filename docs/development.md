# Development

[`CLAUDE.md`](../CLAUDE.md) holds the architecture rules, protocol invariants and definition of done,
for people and coding agents alike.

## Setup

The runtime is standard library only, and stays that way, and so are the tests. The gates below need
development tools. On Debian and Ubuntu, install `python3-venv` first:

```bash
python -m venv .venv && .venv/bin/pip install --upgrade pip
.venv/bin/pip install --group dev
python tools/check.py
```

## Tests

```bash
python tests/run_all.py        # everything, ~25 s
python tests/test_protocol.py  # one file
```

They cover framing, crypto, the protocol and file transfer over **modelled clipboards**: lost
frames, noise, slow access, two clipboards with a sync delay, leftovers from earlier runs, busy or
hung clipboards, dead peers. `test_forward.py` uses real TCP connections on `127.0.0.1`.
`test_cli.py` runs two real CLI processes over a file-backed clipboard. None of them touches your
clipboard.

`tests/real_clipboard.py` does, and **overwrites it**. It sends files and connects programs over the
real clipboard of one machine. CI runs it on macOS and Windows.

What has only been checked by hand, or not at all, is listed under
[Where it has been tried](../README.md#where-it-has-been-tried).

## Gates

Most of this code is written by coding agents, so what can be checked by a machine is.

| gate | catches | runs |
|---|---|---|
| `ruff` | likely bugs, security problems, `except` clauses that are too broad, leftovers, functions that are too complex | on each edit by Claude, `check.py`, CI |
| `mypy` | wrong types, for Linux and Windows, and functions without annotations | `check.py`, CI |
| tests | wrong behaviour, forbidden imports, new `# noqa` and the like | `check.py`, CI on three systems |
| `coverage` | code that no test runs: at least 94% of lines and branches, on Linux | `check.py`, CI |
| `mutmut` | changed code that the tests run but don't check | `mutate.py`, CI |

```bash
python tools/check.py              # all but the last, ~25 s
.venv/bin/python tools/mutate.py   # the last, for what differs from origin/main
```

Claude Code runs `check.py` by itself before it finishes, if code has changed: see
[`.claude/hooks/check.py`](../.claude/hooks/check.py). Its output goes back to the agent.

`mutate.py` puts small errors into the changed code, such as `<` for `<=`, and runs the tests of that
module against each, the fastest first. At least 80% have to make a test fail; some errors make no
difference. It lists the others. Lines where only comments or annotations changed don't count. It
takes about a minute for a small change, and a bit over two for 125 errors in the engine, on 16
processors. It leaves out `cli` and `bootstrap`, constants outside functions, and functions with a
decorator such as `@property`.

## Benchmarks

```bash
python benchmarks/run.py                        # measure the working tree
python benchmarks/run.py --against origin/main  # is my change slower?
```

They run on a modelled clipboard too. [Performance](performance.md) quotes the results.

## Architecture

Dependencies point inwards, from the edges to the core. `tests/test_architecture.py` enforces that.

```mermaid
flowchart LR
    cli --> transfer & pipe & forward & clipboard & console & bootstrap & transport
    forward --> mux & socks
    transfer & pipe & forward & mux --> stream
    stream --> frame & secure & transport
    clipboard --> transport
```

`stream` stands for the whole engine here: `Connection`, and the modules only it uses (`protocol`,
`buffers`, `segment`, `timer`, `pacing`, `link`). `CLAUDE.md` lists what each module is for.

The core knows the clipboard only as a `Transport`. To support another platform, add a `Backend` in
[`clipboard.py`](../clipstream/clipboard.py); nothing else has to change.
