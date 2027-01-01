# Troubleshooting

Try a small file first on a link you haven't used before. `--debug` on both sides logs every frame
read and written, with the time.

## Nothing connects

**`handshake timed out`**: no frame of the peer has arrived. Check that

- the other side is running. Each side waits 30 s, except `pipe --listen` and
  `forward --listen`, which wait as long as it takes.
- one side is active and the other passive. That is so for `send` and `recv` unless you use
  `--role`, and for `pipe` and `forward` if exactly one side has `--listen`.
- copying text by hand works, in both directions. Some remote desktops only allow one.

**`... its frames can't be decoded: ...`**: there is a peer, but it uses another password, or only one side uses one. Or
it is a version of clipstream with another protocol: then the message says so, and `clipstream --version` shows which
version each side has. With [`--via`](via.md), it may also be that one
side writes to a file, and the command that the other reads it with doesn't print all bytes unchanged. Let the first
write with a command too, then the file only holds text.

**`no clipboard helper found`**: on Linux with X11 or GNOME, install `wl-clipboard`, `xclip` or `xsel`. Or do [without
a clipboard](via.md).

**With [`--via`](via.md)**: both sides must use the same file or key. With one for each direction, what is `--via-in` on
one side is `--via-out` on the other. For a container, share the folder, not only the file.

**`can't read ...` or `can't write ...`**: the two sides are probably [different
users](via.md#if-the-two-sides-are-different-users).

**`... holds something else, which would be lost`**: the file isn't one of clipstream's. If you don't need it,
delete it.

## The commands don't fit together

**`expected ... on the other side, but found ...`**: `send` needs `recv` on the other side, and `pipe` and
`forward` need the same command. The side that waits for a connection, such as `recv` and those with `--listen`,
goes on waiting, so just run the right command on the other. If it waits for long, it also mentions this.

## It connects, but no data arrives

Many links refuse texts over some size. clipstream notices that, and sends less at a time, down to 64 KiB of data, which
makes 88 KB of text. If the link takes even less, the side that sends says after 60 s that `a frame ... never
arrived`. Then use a smaller `--mtu` there, such as 16.

| link | largest text |
|---|---|
| `xrdp` with FreeRDP | 1 MiB |
| Windows Cloud Clipboard | about 100 KB |

If you know the limit, `--mtu` saves the time to find it: see [choosing it](performance.md#choosing---mtu).

## It stalls for a few seconds

Over RDP, reading the clipboard can hang for seconds if the text changes again before it has
arrived. clipstream leaves some time between its frames, and more once that has happened. With both sides sending at
will, it can still happen now and then, as they may write at the same moment.

If nothing arrives any more in either direction, try to copy something by hand. If that doesn't arrive either, the
clipboard of the RDP session itself has stopped: connect to it again. Between `xrdp` and FreeRDP, that seems to happen
in about one of 100 sessions of a minute with many small requests, whatever clipstream does.

In a long transfer, it may also be an attempt to send more at a time, which fails if the link has a limit. That costs
about 5 s, once. `--debug` says so: `frame size is now ...`. With `--max-mtu 256`, there are no such attempts. If you
know the limit, [choose the size](performance.md#choosing---mtu) by it instead: that is faster, too.

## Windows flicker, or lose the focus

That happens on Wayland, if the first message shows `backend=wl-clipboard`. Only the window with the
focus may use the clipboard there, so `wl-copy` and `wl-paste` open a tiny one each time. What you type
meanwhile may get lost.

clipstream doesn't need them, nor any window, if the compositor has a protocol for clipboard managers:
`ext-data-control-v1` or `wlr-data-control-unstable-v1`. KDE Plasma has one, and so do Sway and others based on
wlroots. GNOME doesn't. There, `--poll 0.3` or [`--max-poll 1`](performance.md#adaptive-polling) make it rarer,
but the first also makes transfers slower.

X11 programs may not get what clipstream has copied until one of their windows has the focus: KDE Plasma only passes
it on then. If clipstream shares the clipboard with such a program, install `xclip` and start clipstream without the
environment variable `WAYLAND_DISPLAY`.

Without `wl-copy`, what was copied last must still come from somewhere when clipstream has ended. So on Wayland a
process stays behind until something else is copied.

## `no response from peer`

The other side has been silent for 60 s. It may have been killed, or the session was disconnected.
If it was only suspended for a while, raise `--idle-timeout`.

`forward` may notice only [some minutes later](forward.md#copying-and-pasting-meanwhile), if you have copied something.

## `forward`: a program can't connect

- **`not allowed by the other side`**: that side needs an [`--allow`](forward.md#what-to-allow) for the target,
  under the same name. It logs what it refuses.
- **`Connection refused`** and the like come from the other machine, where the service can't be reached.
- **`not a SOCKS5 request`**: the program takes the port of `-D` for another kind of proxy, such as HTTP.
- **Names aren't found** through `-D`: the program looks them up itself. [Let the proxy do
  it](forward.md#as-a-proxy).
- **It connects, but a large answer is cut off by a reset**: the service may have closed the connection while the
  program was still sending, for example because it refused an upload. [Then the rest of the answer is
  lost](forward.md#what-to-expect).

## Other programs and the clipboard

- **Copying and pasting** clashes with clipstream, which owns the clipboard while it runs. It
  recovers when a frame is overwritten, but don't press Ctrl+C to copy during a transfer. Only `forward`
  [leaves alone what you copy](forward.md#copying-and-pasting-meanwhile), while nothing is being transferred.
- **Clipboard managers** see every frame as a new entry: about 400 of 350 KB, plus as many small
  ones, for 100 MiB of incompressible data. That can push out your own history and leave the data in
  it, on both machines. Pause them during a transfer, or clear their history afterwards, and use a
  [password](security.md) for anything sensitive.
