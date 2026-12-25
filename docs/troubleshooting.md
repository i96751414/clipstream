# Troubleshooting

Try a small file first on a link you haven't used before. `--debug` on both sides logs every frame
read and written, with the time.

## Nothing connects

**`handshake timed out`**: no frame of the peer has arrived. Check that

- the other side is running. Each side waits 30 s, except `pipe --listen`, which waits as long as it
  takes.
- one side is active and the other passive. That is so for `send` and `recv` unless you use
  `--role`, and for `pipe` if exactly one side has `--listen`.
- copying text by hand works, in both directions. Some remote desktops only allow one.

**`... its frames can't be decoded: different password or version?`**: there is a peer, but it uses
another password, or a version of clipstream with another protocol.

**`no clipboard helper found`**: on Linux, install `wl-clipboard`, `xclip` or `xsel`.

## It connects, but no data arrives

The link probably refuses texts of that size. Lower `--mtu` on the side that sends:

| link | largest text | use |
|---|---|---|
| `xrdp` with FreeRDP | 1 MiB | `--mtu 700` or less; 1024 fails |
| Windows Cloud Clipboard | about 100 KB | `--mtu 70` |

The default of 256 fits the first, but not the second.

## It stalls for a few seconds

Over RDP, reading the clipboard can hang for seconds if the text changes again before it has
arrived. clipstream notices that and leaves more time between its frames from then on. A connection
over which requests are answered usually stalls only once or twice; with both sides sending at will,
it can still happen now and then.

## `no response from peer`

The other side has been silent for 60 s. It may have been killed, or the session was disconnected.
If it was only suspended for a while, raise `--idle-timeout`.

## Other programs and the clipboard

- **Copying and pasting** clashes with clipstream, which owns the clipboard while it runs. It
  recovers when a frame is overwritten, but don't press Ctrl+C to copy during a transfer.
- **Clipboard managers** see every frame as a new entry: about 400 of 350 KB, plus as many small
  ones, for 100 MiB of incompressible data. That can push out your own history and leave the data in
  it, on both machines. Pause them during a transfer, or clear their history afterwards, and use a
  [password](security.md) for anything sensitive.
