# Usage

## Installing

clipstream needs Python 3.11.4 or newer and nothing else from PyPI.

| system | clipboard access |
|---|---|
| Windows, macOS | built in |
| Linux, Wayland on KDE Plasma and others with a [protocol for clipboard managers](troubleshooting.md#windows-flicker-or-lose-the-focus) | built in |
| Linux, Wayland on GNOME | `wl-clipboard` |
| Linux, X11 | `xclip` or `xsel` |

```bash
pip install https://github.com/i96751414/clipstream/archive/main.zip
```

That adds a `clipstream` command. Without installing, run `python -m clipstream` in a copy of the
repository; the two are the same.

Both ends must run the same protocol version, so use the same version of clipstream on both.
`clipstream --version` shows it.

### Getting it onto a machine without a network

clipstream is small enough to go through the clipboard by hand:

1. Run `clipstream bootstrap`. It copies a Python script, about 88 KB of text.
2. On the other machine, paste that into a new file in a text editor. Any name will do, for example
   `clip.py`.
3. Run it with Python. It takes the same arguments as `clipstream`:

```bash
python clip.py recv --dest ./incoming
```

Paste before you start a transfer, which replaces what is on the clipboard. If its data
is damaged or cut short, the script refuses to run. If the text doesn't arrive at all, the link has a
lower size limit, and transfers will need a
[smaller `--mtu`](troubleshooting.md#it-connects-but-no-data-arrives) too.

The script is made from the clipstream you run, so both sides have the same version. It runs from
memory and writes nothing to disk. To keep clipstream there as ordinary files, which also start a
little faster, let it write them to a new folder. Python can run that:

```bash
python clip.py install ./tools/clipstream
python ./tools/clipstream recv --dest ./incoming
```

It never changes a folder that exists. For a newer version, delete the old one first. Only the pasted
script has `install`: any other copy of clipstream consists of files already.

`clipstream bootstrap --print > clip.py` writes the script directly, without the clipboard.
Not in Windows PowerShell 5, whose `>` writes UTF-16, which Python can't run: use `cmd` there.

## Sending files and folders

Start the receiver first. Each side waits up to 30 s for the other.

```bash
clipstream recv --dest ./incoming     # receiver
clipstream send ./bigfile.zip         # sender: a file ...
clipstream send ./a_whole_folder      # ... or a folder
```

- Files and folders are sent as a streamed tar, with no temporary copy.
- A file only gets its name, and replaces an older one, once it is complete. Until then it is
  called `.<random>.part`. If a transfer breaks off, the files already complete stay. A
  `.part` file only stays if clipstream is killed, or if the disk hangs for more than 5 s.
- If the path to send is a symlink, what it points to is sent, under the link's name. Symlinks
  inside a folder are sent as links.
- Entries that could write outside the destination are left out and listed. That includes
  harmless ones, such as the absolute symlinks in a Python venv. So are devices, named pipes and
  sockets, which are no files. Both sides then exit with status 1,
  and `recv` has the longer list, up to 1 MiB of it.
- If the receiver can't make a link, as on Windows without the permission to make symlinks, the
  transfer fails with an error.
- `send` succeeds only after the receiver has extracted everything.

Messages go to standard error. The progress of a transfer is only shown on a terminal.

## Options

These work with `send`, `recv`, [`pipe`](pipe.md) and [`forward`](forward.md), unless noted. `forward` has
[some more](forward.md). `bootstrap` only takes
`--print`, and `install` none:

| option | default | meaning |
|---|---|---|
| `--mtu KIB` | 256 | max data per clipboard write, after compression. The clipboard text is a third larger. Less is used if the link doesn't take that. See [choosing it](performance.md#choosing---mtu) |
| `--max-mtu KIB` | 4096, or `--mtu` if given | a long transfer also tries more per write, up to this, and keeps to it if it is faster. `--max-mtu 256` turns that off |
| `--via`, `--via-in`, `--via-out`, `--via-token` | the clipboard | use [a file or commands](via.md) instead, also on the other side |
| `--poll S` | 0.005 on Windows, macOS, [most of Wayland](#installing) and for files, else 0.03 | clipboard poll interval; small writes are also held back this long, but no more than 5 ms, to go in one frame |
| `--max-poll S` | off | while nothing happens, look less and less often, up to this many seconds apart, 2 at most, and at most an eighth of `--idle-timeout`. See [adaptive polling](performance.md#adaptive-polling) |
| `--idle-timeout S` | 60 | give up when the peer is silent this long. With `forward`, that can take [longer after you copy something](forward.md#copying-and-pasting-meanwhile) |
| `--rewrite-pause S` | 0.1 | if another program keeps replacing our frames and the peer is silent, wait up to this long before writing them again; 0 = never wait |
| `--no-compress` | off | skip zlib (use for already-compressed data) |
| `--password PW` | none | encrypt with this password. It may show in the process list, so prefer one of the next two |
| `--ask-password` | off | prompt for the password |
| `--debug` | off | log every frame, and the time of each message |
| `--dest DIR` | `.` | where to put what arrives (`recv` only) |
| `--no-folder-limit` | off | receive [more than about 400,000 folders](security.md#what-arrives), which takes memory (`recv` only) |
| `--role active\|passive` | sender=active | override who opens the connection (`send` and `recv`) |
| `--listen` | off | wait for the other side (`pipe` and `forward`) |
| `--print` | off | write to standard output instead of the clipboard (`bootstrap` only) |

The environment variable `CLIPSTREAM_PASSWORD` also sets the password.

## Exit status

| status | meaning |
|---|---|
| 0 | the data has been delivered; for `bootstrap` and `install`, the copy was made |
| 1 | an error, or `recv` left out unsafe entries. `send` too then, though the rest has arrived |
| 2 | wrong options |
| 130 | interrupted, by Ctrl+C or a signal. For `forward`, that is the normal end; the other side then exits with 1 |

Errors and Ctrl+C are reported to the other side, with the reason. For `pipe`, see also
[what its exit status means](pipe.md#in-scripts).
