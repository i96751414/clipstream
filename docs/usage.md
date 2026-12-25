# Usage

## Installing

clipstream needs Python 3.11.4 or newer and nothing else from PyPI.

| system | clipboard access |
|---|---|
| Windows, macOS | built in |
| Linux, Wayland | `wl-clipboard` |
| Linux, X11 | `xclip` or `xsel` |

```bash
pip install https://github.com/i96751414/clipstream/archive/main.zip
```

That adds a `clipstream` command. Without installing, run `python -m clipstream` in a copy of the
repository; the two are the same.

Both ends must run the same protocol version, so use the same version of clipstream on both.

### Getting it onto a machine without a network

clipstream is small enough to go through the clipboard by hand. In a clone of the repository, turn
it into about 40 KB of text:

```bash
git archive --format=tar.gz HEAD clipstream | base64 > clipstream.b64
```

Copy the contents of that file, paste them into a text editor on the other machine, and save them
as `clipstream.b64` there too. Then unpack it in the same folder:

```bash
python -c "import base64, io, tarfile; tarfile.open(fileobj=io.BytesIO(base64.b64decode(open('clipstream.b64').read()))).extractall(filter='data')"
python -m clipstream --help
```

## Sending files and folders

Start the receiver first. Each side waits up to 30 s for the other.

```bash
clipstream recv --dest ./incoming     # receiver
clipstream send ./bigfile.zip         # sender: a file ...
clipstream send ./a_whole_folder      # ... or a folder
```

- Files and folders are sent as a streamed tar, with no temporary copy.
- A file only gets its name, and replaces an older one, once it is complete. Until then it is
  called `.<random>.part`. If a transfer breaks off, the files already complete stay.
- If the path to send is a symlink, what it points to is sent, under the link's name. Symlinks
  inside a folder are sent as links.
- Entries that could write outside the destination are left out and listed. That includes
  harmless ones, such as the absolute symlinks in a Python venv. `recv` then exits with status 1.
- `send` succeeds only after the receiver has extracted everything.

Messages go to standard error. The progress of a transfer is only shown on a terminal.

## Options

These work with `send`, `recv` and [`pipe`](pipe.md), unless noted:

| option | default | meaning |
|---|---|---|
| `--mtu KIB` | 256 | max data per clipboard write, after compression. The clipboard text is a third larger. See [choosing it](performance.md#choosing---mtu) |
| `--poll S` | 0.005 on Windows and macOS, else 0.03 | clipboard poll interval; small writes are also held back this long, to go in one frame |
| `--idle-timeout S` | 60 | give up when the peer is silent this long |
| `--rewrite-pause S` | 0.1 | if another program keeps replacing our frames and the peer is silent, wait up to this long before writing them again; 0 = never wait |
| `--no-compress` | off | skip zlib (use for already-compressed data) |
| `--password PW` | none | encrypt with this password. It may show in the process list, so prefer one of the next two |
| `--ask-password` | off | prompt for the password |
| `--debug` | off | log every frame, and the time of each message |
| `--dest DIR` | `.` | where to put what arrives (`recv` only) |
| `--role active\|passive` | sender=active | override who opens the connection (`send` and `recv`) |
| `--listen` | off | wait for the other side (`pipe` only) |

The environment variable `CLIPSTREAM_PASSWORD` also sets the password.

## Exit status

| status | meaning |
|---|---|
| 0 | the data has been delivered |
| 1 | an error, or `recv` left out unsafe entries |
| 2 | wrong options |
| 130 | interrupted, by Ctrl+C or a signal |

Errors and Ctrl+C are reported to the other side, with the reason. For `pipe`, see also
[what its exit status means](pipe.md#in-scripts).
