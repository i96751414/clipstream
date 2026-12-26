# Development

[`CLAUDE.md`](../CLAUDE.md) holds the architecture rules, protocol invariants and definition of done,
for people and coding agents alike.

## Setup

The runtime is standard library only, and stays that way. Lint and type checks need two development
tools. On Debian and Ubuntu, install `python3-venv` first:

```bash
python -m venv .venv && .venv/bin/pip install --upgrade pip
.venv/bin/pip install --group dev
.venv/bin/ruff check . && .venv/bin/mypy
```

## Tests

```bash
python tests/run_all.py        # everything, ~10 s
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
