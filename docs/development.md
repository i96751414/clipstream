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
clipboard. One test of `test_via.py`, of a file that several users share, only runs as root: CI does that on Linux.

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
| Hypothesis | damaged, hostile or just unusual input that breaks something | `check.py`, CI |
| `coverage` | code that no test runs: at least 94% of lines and branches, on Linux | `check.py`, CI |
| `zizmor` | GitHub workflows that could be abused | `check.py`, CI |
| `mutmut` | changed code that the tests run but don't check | `mutate.py`, CI |

```bash
python tools/check.py              # all but the last, ~25 s
.venv/bin/python tools/mutate.py   # the last, for what differs from origin/main
```

Claude Code runs `check.py` by itself before it finishes, if code has changed: see
[`.claude/hooks/check.py`](../.claude/hooks/check.py). Its output goes back to the agent.

`mutate.py` answers one question: would the tests notice if the changed code were wrong? It takes the
code that differs from the base commit and puts one small error at a time into it, such as `<` for `<=`,
each in its own copy of the project. Then it runs the tests of that module against the copy, the
fastest first. An error is caught if a test fails or takes far longer than normal. At least 80% have to
be caught; some errors make no difference. It lists the others: each is a change to the code that no
test objects to.

Lines where only comments or annotations changed don't count. Text in quotes, constants outside
functions, and functions with a decorator such as `@property` are left out. It takes about a minute for
a small change, and a bit over two for 165 errors in the engine and `cli`, on 16 processors. Changes
to much of `cli` take longer, up to seven: its tests wait for real processes. A large change to the engine, with 850
errors, takes 16. CI shares them between four machines, with `--part`, and then decides on all of them together.

[`tests/generated.py`](../tests/generated.py) says what has to hold whatever arrives: nothing received
is ever wrong, no archive writes outside the destination, only what is allowed is connected to. Hypothesis
makes up the input: messages in any order, lost and old frames, forged archives. As a gate it is the
same input each time, or it could fail by chance. After a change to code that handles what the peer
sends, look for more, with 10,000 new inputs for each test. That takes a few minutes:

```bash
.venv/bin/python tests/generated.py 10000
```

If that finds something, it shows the smallest input that does. Fix it, with a normal test for that input.

Workflows name the exact commit of each action they use, as a tag can be moved to other code.
Dependabot proposes newer ones monthly.

## Benchmarks

```bash
python benchmarks/run.py                        # measure the working tree
python benchmarks/run.py --against origin/main  # is my change slower?
python benchmarks/run.py --only mux --rounds 7  # only some of it, but more often
python benchmarks/run.py --long                 # also long transfers, which try larger frames
```

They run on a modelled clipboard too, apart from two rows for [a real file and real commands](via.md#speed). [Performance](performance.md) quotes the results.

## Architecture

Dependencies point inwards, from the edges to the core. `tests/test_architecture.py` enforces that.

```mermaid
flowchart LR
    cli --> transfer & pipe & forward & clipboard & via & console & bootstrap & transport
    forward --> mux & socks
    transfer & pipe & forward & mux --> stream
    stream --> frame & secure & transport & encoding
    frame --> encoding --> transport
    clipboard & via --> command & transport
    clipboard --> wayland --> transport
    via --> encoding
```

`stream` stands for the whole engine here: `Connection`, and the modules only it uses (`protocol`,
`buffers`, `segment`, `sizing`, `timer`, `pacing`, `link`). Any module may use `util`, which depends on none.
`CLAUDE.md` lists what each module is for.

The core knows the clipboard only as a `Transport`. To support another platform, add a `Backend` in
[`clipboard.py`](../clipstream/clipboard.py); nothing else has to change.
