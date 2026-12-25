# clipstream

A reliable, full-duplex byte stream — and a file/folder transfer tool — that
runs **entirely over a shared clipboard**. Anywhere two machines share a
clipboard (an RDP/VNC/Citrix session with clipboard sync, a VM with
guest↔host clipboard integration, a KVM switch, Windows Cloud Clipboard) you
can move data between them with no network, no open ports, and no SSH.

clipstream treats the clipboard as a slow, lossy, single-slot wire and runs a
TCP-like protocol (handshake, sequence/ack, retransmission, collision detection
and randomized resync) on top of it. Pure standard library — no dependencies.

## Why it's shaped the way it is

The clipboard holds **exactly one value** and every write **fully replaces**
it. So, unlike a real link, you can never have more than one frame in flight:
the medium is inherently half-duplex and single-slot. That has one big
consequence for performance:

> **A sliding window is impossible.** Throughput ≈ `frame_payload / round_trip`.

The levers that *do* help, and which clipstream pulls, are therefore:

1. **Big frames** — fewer round trips. `--mtu` defaults to 256 KiB.
2. **Compression** — more useful bytes per frame (zlib, automatic, per-segment,
   only kept when it actually shrinks the data). The MTU limits the
   *compressed* size: a segment takes in data until its frame is full (at most
   4 MiB of input), and is prepared while the previous one awaits its ACK.
3. **Fast change-detection** — Windows and macOS have a change counter
   (`GetClipboardSequenceNumber()`, `NSPasteboard.changeCount`). It lets a peer notice
   "nothing changed" without reading the (large) clipboard, so the poll loop is cheap
   and can run every 5 ms (or as often as Windows' timers allow, which may be every
   15 ms). Linux falls back to content polling, every 30 ms.

Modelled throughput on Linux (one shared slot where every clipboard read or write
takes a fixed time). With polling every 5 ms, as on Windows and macOS, it is about 10%
more on average. How the polling of both ends falls into step makes single figures up to 20%
higher or lower:

| data | frame size | 50 ms per op | 100 ms per op |
|---|---|---:|---:|
| incompressible | 256 KiB (default) | ~1.1 MiB/s | ~0.6 MiB/s |
| | 1024 KiB (`--mtu 1024`) | ~3.2 MiB/s | ~2.2 MiB/s |
| source code | 256 KiB (default) | ~3.8 MiB/s | ~2.1 MiB/s |
| | 1024 KiB (`--mtu 1024`) | ~12 MiB/s | ~6.2 MiB/s |

The model charges the same time for any frame size. A real clipboard takes longer
for a larger one, and may refuse it, so expect less than this from a large `--mtu`
and try it on your link first. `--mtu 1024` fails over RDP between `xrdp` and FreeRDP,
where no text of more than 1 MiB gets through. `--mtu 700` works there.

Measured by `python benchmarks/run.py --scale 4`, with `--mtu 1024` and `--op 100`
for the other rows and columns, on 8 MiB of random data and 16 MiB of source code.
Smaller transfers are somewhat slower. Connecting and closing are not included; they
add about 2 s to each transfer.

## Protocol

* **Framing** (`frame.py`): a compact binary header + payload + `crc32`,
  optionally encrypted, then base64-encoded with a `CS3:` ASCII tag. The tag
  lets a peer *cheaply reject* foreign clipboard content (a human pressing
  Ctrl+C) without a full decode; `src` (role) lets a peer never mistake its own
  frame for the other's.
* **Reliable stream** (`stream.py`, `protocol.py`): a **per-direction stop-and-wait ARQ**
  (window 1 — forced by the single-slot medium). Full duplex is emulated by
  *piggybacking*: every frame carries the sender's unacked segment **and** a
  cumulative ACK of the other direction, so a frame never loses information by
  overwriting an earlier one. An ACK waits up to 10 ms for the app's answer, if it
  tends to give one or the peer has ended its stream, so that both fit in one frame.
  Duplicates are re-acked, never re-delivered.
* **Loss & collisions**: an unacked segment is retransmitted after a timeout
  derived from the measured round trip, with exponential backoff + jitter so
  two waiting peers don't keep colliding. Every transmission is numbered: that
  keeps round-trip samples exact, exposes old frames, and makes retransmissions
  distinct text so sync tools don't skip them as "unchanged".
* **Quick successions**: over RDP, reading the clipboard can hang for seconds if the text
  changes again before it has arrived. If data written within a round trip of another
  frame takes far longer than usual to be read (over 3 s and four round trips), that has
  probably happened, unless the last three such frames arrived in time. From then on,
  they are kept half a round trip apart, and more if that wasn't enough. So a connection
  over which requests are answered usually stalls only once or twice; with both sides
  sending at will, it can still happen now and then.
* **Handshake**: three-way SYN / SYN-ACK / ACK; both sides contribute to the
  session id. The last ACK also waits up to 10 ms, to carry the first data. The passive
  side reports a connection only after the peer has
  answered it, so frames left on the clipboard by an earlier run can't connect to
  it. At worst it answers one for 30 s.
* **Teardown**: FIN is sequenced like data, so EOF is delivered reliably.
  `send` succeeds only after the receiver has extracted everything. The side
  that sent the last ACK lingers about a second in case it got
  lost, or up to 5 s if the other keeps retrying.
* **Failures**: errors and Ctrl+C are reported to the other side with a reason
  (RST). A connection request from anyone else only ends a connection if its peer
  then stays silent for about 20 s, or longer on a slow link: it has probably
  restarted. A peer that vanishes is noticed after `--idle-timeout`; idle connections
  are probed so they aren't mistaken for dead ones. A busy clipboard is retried for
  15 s before giving up.
* **Flow control**: a receiver with 8 MiB of unread data asks the sender to
  pause.

Both ends must run the same protocol version.

## Install / run

No install needed (stdlib only), just Python 3.11.4 or newer. Linux needs one
of `wl-clipboard`, `xclip`, or `xsel`; macOS and Windows work out of the box.

```bash
# receiver (start first)
python -m clipstream recv --dest ./incoming

# sender (on the other machine / session, sharing the clipboard)
python -m clipstream send ./bigfile.zip
python -m clipstream send ./a_whole_folder
```

Both a file and a directory tree are sent as a streamed tar (no temp copy;
extraction uses the tar `data` filter to block path traversal). If the path to send
is a symlink, what it points to is sent, under the link's name; symlinks inside a
folder are sent as links. Entries that
filter rejects, such as absolute symlinks in a Python venv, are left out and
listed, and `recv` then exits with status 1. A file only gets its name, and replaces
an older one, once it is complete (until then it is called `.<random>.part`); if a
transfer breaks off, those already complete stay.

### Connecting programs

`pipe` connects its standard input and output to those of a `pipe` on the other
side, both ways at once and as the bytes come, like netcat:

```bash
# one side (start first; waits until the other side connects)
python -m clipstream pipe --listen | psql mydb

# the other side (gives up after 30 s if nobody listens)
pg_dump mydb | python -m clipstream pipe
```

* Each direction ends on its own, so a program can answer after it has seen the end
  of its input. If standard input is a terminal, `pipe` ends when the other side does;
  elsewhere, add `</dev/null` if there is nothing to send.
* If the connection fails, `pipe` exits with status 1, but the program reading from
  it only sees its input end. Check for that in scripts: `set -o pipefail`.
* Exit status 0 means that the other `pipe` has the data, not that it could write it
  or that the program behind it accepted it. Only both sides' status tells.
* If the program feeding `pipe` fails, the other side just sees the data end.
* `--ask-password` needs a terminal. Elsewhere, set `CLIPSTREAM_PASSWORD`.

SSH can run through it, if the other machine has an SSH server. There, connect a
listener to the server, for example with `socat`; it serves one connection. (`socat`
is not suited to every server: it stops `pipe` as soon as both sides have ended, so
the end of an answer can be cut off. The other side then fails with an error.)

```bash
socat -t60 EXEC:"python -m clipstream pipe --listen" TCP:localhost:22  # other machine
ssh -C -o ProxyCommand="python -m clipstream pipe" user@other-machine
```

### Useful flags

| flag | default | meaning |
|---|---|---|
| `--mtu KIB` | 256 | max data per clipboard write, after compression. The clipboard text is a third larger, so use about 70 for Win10 Cloud Clipboard (~100 KB), and at most 700 if the link takes 1 MiB |
| `--poll S` | 0.005 on Windows and macOS, else 0.03 | clipboard poll interval; small writes are also held back this long, to go in one frame |
| `--idle-timeout S` | 60 | give up when the peer is silent this long |
| `--rewrite-pause S` | 0.1 | if another program keeps replacing our frames and the peer is silent, wait up to this long before writing them again; 0 = never wait |
| `--no-compress` | off | skip zlib (use for already-compressed data) |
| `--password PW` | — | encrypt (also `CLIPSTREAM_PASSWORD`, or `--ask-password`) |
| `--role active\|passive` | sender=active | override who opens the connection (`send` and `recv`) |
| `--debug` | off | log every frame, and the time of each message |

Messages go to standard error. The progress of a transfer is only shown on a terminal.

### Library API

```python
from clipstream import Connection, ClipboardTransport, get_backend

with Connection(ClipboardTransport(get_backend()), active=True) as conn:
    conn.connect()       # the other side uses active=False
    conn.send(b"hello")  # socket-like, thread-safe, reliable, ordered
    data = conn.recv()   # b"" at EOF
```

Leaving the block closes the connection, and raises if delivery isn't confirmed.
An exception inside it aborts the connection instead, so the peer can't take a
partial stream for a complete one. Without `with`, call `close()` and then
`shutdown()`, or `abort()` on failure.

Timeouts raise `ConnectionTimeout` (the connection stays usable); a lost or
aborted connection raises `ConnectionError`, never a fake EOF.

The library prints nothing. Every frame is logged to the `clipstream` logger of Python's
`logging`, at level `DEBUG`.

## Security

With `--password`, frames are encrypted-then-MAC'd using a **stdlib-only**
construction (PBKDF2 key derivation, SHAKE-256 keystream, HMAC-SHA256 tag — see
`secure.py`). This keeps casual clipboard snoopers and accidental
cross-talk out, but it is **hand-rolled and unaudited**. For strong
confidentiality, drop in `cryptography`'s AES-256-GCM in place of `Cipher`.
Without a password, frames are plaintext base64 — anything that can read the
clipboard can read the data.

## Status / testing

* `tests/` covers framing, crypto, the protocol and file transfer over
  **modelled clipboards**: lost frames, noise, slow access, two clipboards with
  a sync delay, leftovers from earlier runs, busy or hung clipboards, dead
  peers. `test_cli.py` runs two real CLI processes over a file-backed clipboard.
* CI also runs `tests/real_clipboard.py`, which sends files and connects programs over
  the **real clipboard** of macOS and Windows, on one machine. Wayland (`wl-clipboard`)
  was checked by hand, and so was X11 (`xclip`) over RDP, between an `xrdp` session and
  a FreeRDP client, with delay and packet loss.
* The RDP clipboard of Windows, Microsoft's clients, and VNC, Citrix and VM links are
  **untested**: smoke-test yours with a small file first.

```bash
python tests/run_all.py        # everything, ~10 s
python tests/test_protocol.py  # one file
```

## Development

`CLAUDE.md` holds the architecture rules, protocol invariants and definition of
done, for people and coding agents alike. Lint and type checks need two
development tools (the runtime stays dependency-free). On Debian and Ubuntu,
install `python3-venv` first:

```bash
python -m venv .venv && .venv/bin/pip install --upgrade pip
.venv/bin/pip install --group dev
.venv/bin/ruff check . && .venv/bin/mypy
python benchmarks/run.py --against origin/main  # is my change slower?
```

## Notes & limits

* Throughput is bounded by clipboard round-trip latency; this is a
  convenience/escape-hatch channel, not a fast pipe.
* It will **clash with normal copy/paste** while running (it owns the
  clipboard); it resyncs afterward, but don't Ctrl+C mid-transfer.
* **Clipboard managers** see every frame as a new entry: about 400 of 350 KB, plus
  as many small ones, for 100 MiB of incompressible data. That can push out your own
  history and leave the data in it, on both machines. Pause them during a transfer,
  or clear their history afterwards, and use `--password` for
  anything sensitive.
* Windows Cloud Clipboard caps synced text (~100 KB) — use `--mtu 70` if you rely on cloud sync rather than a direct RDP/VM channel.
* Getting files past a locked-down RDP/Citrix clipboard may violate that
  system's policy — make sure you're allowed to.
