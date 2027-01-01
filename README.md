<p align="center">
  <img src="docs/assets/banner.svg" alt="clipstream: files, folders and pipes, over nothing but a shared clipboard" width="100%">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/python-3.11.4%2B-2540d9" alt="Python 3.11.4 or newer">
  <img src="https://img.shields.io/badge/platform-Linux%20%7C%20macOS%20%7C%20Windows-2540d9" alt="Runs on Linux, macOS and Windows">
  <img src="https://img.shields.io/badge/dependencies-none-2540d9" alt="No dependencies">
</p>

You are in a remote desktop session. There is no network between the two machines, no SSH and
no shared drive, but copy and paste works. That is all clipstream needs.

It treats the clipboard as a slow, lossy wire that holds one message at a time, and runs a
TCP-like protocol over it: handshake, acknowledgements, retransmission. What comes out is a
reliable, full-duplex byte stream, and a tool that sends files and folders through it.

<p align="center">
  <img src="docs/assets/demo.gif" alt="Two terminals. One sends a folder of photos with clipstream send, the other receives it with clipstream recv. Below, the text on the clipboard changes all the time. At the end, the checksums on both sides are the same." width="100%">
</p>

<sub>A real recording, with a file in place of the clipboard (hence `backend=file`) and 50 ms for each
read or write. [See it frame by frame.](docs/protocol.md#one-transfer)</sub>

## Quick start

You need Python 3.11.4 or newer on both machines, and copy and paste between them in both
directions. Linux with X11 or GNOME also needs `wl-clipboard`, `xclip` or `xsel`; macOS, Windows, and
KDE and most other Wayland desktops work out of the box.

```bash
pip install https://github.com/i96751414/clipstream/archive/main.zip
```

Start the receiver first, then the sender on the other machine:

```bash
clipstream recv --dest ./incoming     # on one side
clipstream send ./a_file_or_folder    # on the other
```

Installing is optional: `python -m clipstream` does the same from a copy of this repository. If
the other machine can't reach GitHub, run `clipstream bootstrap` and
[paste what it copies into a file there](docs/usage.md#getting-it-onto-a-machine-without-a-network).

> [!IMPORTANT]
> clipstream takes over the clipboard while it runs, on both machines. Don't copy anything until
> it is done, and pause your clipboard manager, which would record every frame. Only an idle
> [`forward`](docs/forward.md#copying-and-pasting-meanwhile) leaves alone what you copy, for 10 minutes.

## What it does

**Sends files and folders.** They are streamed as a tar, without a temporary copy. A file only
gets its name once it is complete.

**Connects programs.** `clipstream pipe` works like netcat, in both directions at once:

```bash
clipstream pipe --listen | psql mydb    # on one side
pg_dump mydb | clipstream pipe          # on the other
```

[Even SSH can run through it.](docs/pipe.md#ssh)

**Forwards ports**, for browsers, database clients and whatever else opens several connections:

```bash
clipstream forward --listen --allow localhost:80    # on the side with the service
clipstream forward -L 8080:localhost:80             # on the other: http://localhost:8080
```

It can also be [a SOCKS proxy](docs/forward.md#as-a-proxy). If there is an SSH server on either side,
prefer SSH over `pipe`.

**Works without a clipboard too**, over a file in a shared folder, or commands that get and set a value.
So a container without a network can reach what you allow, and nothing else:

```bash
clipstream forward --listen --allow localhost:5432 --via file:/srv/shared/slot    # on the host
clipstream forward -L 5432:localhost:5432 --via file:/shared/slot                 # in the container
```

[What that needs](docs/via.md), also if both sides are different users.

**Works as a library.** `Connection` is a socket-like object:

```python
from clipstream import Connection, get_backend

with get_backend() as clipboard, Connection(clipboard, active=True) as conn:
    conn.connect()       # the other side uses active=False
    conn.send(b"hello")  # thread-safe, reliable, ordered
    data = conn.recv()   # b"" at the end of the stream
```

**Never pretends.** Lost frames are sent again, also when something else gets copied in the
middle. A broken connection ends in an error, never in a file that looks complete but isn't.

**Encrypts, if you ask it to**, with `--ask-password`. The construction is hand-rolled and
unaudited, so read [what it does and doesn't protect](docs/security.md) first.

## How fast is it?

Fast enough for documents, logs and source trees; a last resort for a disk image. These figures
are for X11, from a model of a clipboard where every read or write takes 50 ms, and 30 ms more for
each MiB of text:

| data | default | `--mtu 1024` |
|---|---:|---:|
| incompressible | ~1.0 MiB/s | ~2.9 MiB/s |
| source code | ~3.4 MiB/s | ~9 MiB/s |

In a long transfer, the default tries larger frames and gets faster. A real clipboard may refuse
those; then it goes on with smaller ones.
[Performance](docs/performance.md) explains what sets the speed and how to tune it.

## Where it has been tried

| link | status |
|---|---|
| macOS and Windows clipboards, on one machine | tested in CI |
| Wayland on KDE Plasma 6.6, on one machine | checked by hand |
| Wayland with `wl-clipboard`, on one machine | checked by hand |
| RDP between `xrdp` (X11, `xclip`) and FreeRDP | checked by hand, with delay and packet loss |
| a file on a container's volume, and Redis, with [`--via`](docs/via.md#where-it-has-been-tried) | checked by hand |
| RDP clipboard of Windows and Microsoft's clients, VNC, Citrix, VMs, KVM switches | **untested**: try a small file first |

If you have a network, SSH or drive redirection, use that instead. And getting files past a
locked-down RDP or Citrix clipboard may violate that system's policy: make sure you're allowed to.

## Documentation

| | |
|---|---|
| [Usage](docs/usage.md) | sending and receiving, all options, exit codes |
| [Connecting programs](docs/pipe.md) | `pipe`, its rules for scripts, and SSH |
| [Forwarding ports](docs/forward.md) | `forward`: many connections, a SOCKS proxy, and what to allow |
| [Without a clipboard](docs/via.md) | `--via`: a shared file, or commands such as `redis-cli` |
| [Troubleshooting](docs/troubleshooting.md) | size limits, clipboard managers, what the errors mean |
| [Performance](docs/performance.md) | measurements, and choosing `--mtu` |
| [Security](docs/security.md) | encryption, and what an untrusted peer can do |
| [Library](docs/library.md) | the `Connection` and `Mux` APIs, and your own transports |
| [Protocol](docs/protocol.md) | how to build a reliable stream on a single slot |
| [Development](docs/development.md) | tests, benchmarks, architecture |

## License

[MIT](LICENSE)
