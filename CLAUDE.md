# clipstream

A reliable byte stream and file transfer over a shared clipboard. Read
`docs/protocol.md` for the protocol overview and the docstrings of `stream.py` and
`frame.py` for detail.

Priorities, in order: **never corrupt or silently lose data**, then **speed**, then
features.

## Commands

```bash
python3 tests/run_all.py                         # everything, ~25 s
python3 tests/test_protocol.py                   # one file
.venv/bin/python tests/generated.py 10000        # look for inputs that break something
python3 tools/check.py                           # all gates but the next one, ~25 s
.venv/bin/python tools/mutate.py                 # do the tests check what I changed?
python3 benchmarks/run.py --against origin/main  # speed against a commit
```

Tests use a small runner in `tests/_util.py`, not pytest: a `test_*.py` file ends with
`main(globals())` and is picked up by `run_all.py`. `tests/generated.py` uses Hypothesis and
is not: add to it what has to hold for any input, above all for what the peer sends.

**Never run `python -m clipstream`, `tests/real_clipboard.py`, `wl-copy`, `xclip` and the
like without asking.** They overwrite the user's real clipboard. Use the models in
`tests/_util.py`, or `tests/_file_clipboard_cli.py` for the real CLI.

## Architecture

Dependencies point inwards, from the edges to the core:

```
cli ──> transfer, pipe ──> stream ──> frame, secure, encoding, transport
 ├────> forward ──> mux ─────┘                                    │
 │         └──────> socks                                         │
 ├────> clipboard (platform adapters) ──> command, wayland ───────┤
 ├────> via (files, commands) ──> command, encoding (its tag) ────┘
 └────> console, bootstrap, transport (its errors)
```

| module | its one job |
|---|---|
| `encoding` | how a frame's packet is stored: the encodings, their tags, and which one fits what a transport holds |
| `frame` | wire format of a packet: `Frame` <-> bytes. No I/O, no state |
| `secure` | encryption of a frame's bytes |
| `stream` | `Connection`: public API, engine thread, locking; wires up the parts below |
| `protocol` | the state machine: what a frame means, what to write next. No I/O, threads or clock |
| `buffers` | the two directions: queued, in flight, received |
| `segment` | cutting and compressing the stream into segments, from a `Source` |
| `sizing` | how much to put in a frame: what the link takes, and what is fast |
| `timer` | when to retransmit |
| `pacing` | when to hold back an ACK, a rewrite or a quick second frame, and when to look less often |
| `link` | reading and writing frames through a `Transport`, and how much of what it holds that takes |
| `transport` | the port: what the core needs from a clipboard, and its errors |
| `command` | running a command for `clipboard` and `via`: only for so long, and only so much of its output |
| `util` | helpers too small for a module of their own, that any module may use. No I/O, no imports of ours |
| `clipboard` | a `Backend` for each platform: the real `Transport` |
| `wayland` | a client for the clipboard protocols of Wayland compositors, for `clipboard` |
| `via` | a file or commands as the `Transport`, instead of a clipboard |
| `transfer` | files and folders as a tar stream over a connection |
| `pipe` | raw bytes between a connection and two files, such as stdin and stdout |
| `mux` | many independent streams over one connection |
| `forward` | TCP connections to and from the streams of a `mux`, and which targets are allowed |
| `socks` | the server side of a SOCKS5 request |
| `bootstrap` | copies of the package: a script to paste on another machine, and a folder to run |
| `console` | showing log records on stderr |
| `cli` | arguments, wiring, messages, exit codes |

`tests/test_architecture.py` enforces this. New modules must be added there; do not add
exceptions to `KNOWN`.

- The core knows the clipboard only as a `Transport`, which carries bytes. Anything that
  differs per platform stays in `clipboard.py`.
- A transport says what it can hold (`Holds`), and stores bytes as they are. Only `encoding`
  knows how a frame is made to fit, and only `link` asks for it.
- Add behaviour with a new class behind an existing interface (a `Backend`, a
  `Transport`), not with platform or mode checks in the core.
- Keep `Connection` to threads, locks and the public API. Protocol decisions go in
  `protocol.py`, which stays free of I/O and takes the time as an argument.
- Messages go to the `clipstream` logger, never through `print`. Only `cli` attaches a
  handler, and only `console` touches `sys.stderr`.
- Pass collaborators in; create them in `cli`. Tests should not need to patch globals.
- Apply SOLID to remove a real problem, not in advance. No interface with a single
  implementation unless it breaks a dependency on I/O, time or a platform.
- Runtime code is standard library only. Python 3.11.4+.

## Protocol invariants

Use the `protocol-change` skill for any change to `frame.py` or the engine (`stream.py`
and the modules only it uses).

- The clipboard holds one value and each write replaces it, so there is at most one
  frame in flight per direction, with one or more segments. No sliding window.
- A frame carries everything its sender still needs to say (unacked segments and
  cumulative ACK), so overwriting an older frame loses nothing. Only if it seems too large
  for the link is it repeated with fewer segments. The others stay queued until those are
  acknowledged.
- A segment never changes once it has been sent: the peer may have it.
- Every write is distinct (`tx`), or sync tools drop it as unchanged.
- End of stream is only reported if the peer's FIN arrived in order. Every failure raises.
- Only the engine thread touches the transport. Clipboard access, compression and
  encoding happen without the lock held.
- Clipboard content is untrusted input: authenticate, then check, then use. Limit sizes.

## Performance

A frame costs about 0.5 ms of CPU, but about 300 ms of clipboard round trip at 50 ms per
operation. So, in this order:

1. Fewer clipboard operations per byte: fuller frames, no needless rewrites or reads.
2. Less waiting: do work ahead, while the peer is busy.
3. CPU and copies of large buffers, only where a measurement shows they matter.

Never claim or assume a speedup: use the `perf-check` skill, and quote its numbers.
Do not make code harder to read for a gain the benchmark cannot show.

## Gates

What each one catches, and how to set them up, is in `docs/development.md`. A hook runs
`tools/check.py` when you stop, if code has changed since it last ran.

- When a gate fails, fix the cause. Never weaken a test, a limit, a rule or a hook to get
  past one; if it is wrong, stop and tell the user.
- Limits and lists of exceptions only ever get stricter: coverage, complexity, `ALLOWED` in
  `tests/test_suppressions.py`.
- For each mutant that `mutate.py` shows as not caught, decide: a missing check, code that
  isn't needed, or a change that makes no difference. Write a test for the first, remove
  the second, and tell the user about the third. Don't test how the code is written just to
  catch one.

## Definition of done

- `tools/check.py` passes, and so does `tools/mutate.py` if anything in `clipstream/`
  changed. A bug fix comes with a test that failed before.
- Changes to anything but `cli`: benchmarked, no regression.
- `README.md` and `docs/` updated if behaviour, flags, limits or quoted figures changed.
  Speed figures are in both the README and `docs/performance.md`.
- Say what was not verified. CI runs `tests/real_clipboard.py` on macOS and Windows, on
  one machine. X11 and RDP were only checked by hand, between `xrdp` and FreeRDP; Windows'
  RDP clipboard and VNC, Citrix and VM links are untested.
