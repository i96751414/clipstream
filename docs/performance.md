# Performance

The clipboard holds exactly one value, and every write replaces it. So there is never more than one
frame on its way, and a sliding window is impossible:

> throughput ≈ data per frame / round trip

clipstream can't shorten the round trip of your clipboard, so it does the rest:

1. **Big frames.** Fewer round trips. `--mtu` defaults to 256 KiB.
2. **Compression.** More useful bytes per frame, with zlib, and only kept where it shrinks the data.
   The MTU limits the *compressed* size: a segment takes in data until its frame is full (at most
   4 MiB of input), and is prepared while the previous one awaits its acknowledgement.
3. **Cheap polling.** Windows and macOS have a change counter (`GetClipboardSequenceNumber()`,
   `NSPasteboard.changeCount`), and most Wayland compositors tell us of each change. That lets a
   peer notice that nothing has changed without reading the clipboard, so it can look every 5 ms, or
   as often as Windows' timers allow, which may be every 15 ms. On X11 and GNOME it has to read the
   content, and does so every 30 ms.

## Measurements

These are for X11 and GNOME, and **modelled**: one shared slot where every clipboard read or write takes a
fixed time.

| data | frame size | 50 ms per op | 100 ms per op |
|---|---|---:|---:|
| incompressible | 256 KiB (default) | ~1.1 MiB/s | ~0.6 MiB/s |
| | 1024 KiB (`--mtu 1024`) | ~4.0 MiB/s | ~2.2 MiB/s |
| source code | 256 KiB (default) | ~3.8 MiB/s | ~2.1 MiB/s |
| | 1024 KiB (`--mtu 1024`) | ~12 MiB/s | ~6.2 MiB/s |

With polling every 5 ms, as on Windows, macOS and most of Wayland, it is about 10% more on average. How the polling of
both ends falls into step makes single figures up to 20% higher or lower.

They were measured by `python benchmarks/run.py --scale 4`, with `--mtu 1024` and `--op 100` for the
other rows and columns, on 8 MiB of random data and 16 MiB of source code. Smaller transfers are
somewhat slower. Connecting and closing are not included; they add about 2 s to each transfer.

For files and commands instead of a clipboard, see [there](via.md#speed).

## Adaptive polling

Without a change counter, as on X11, GNOME and with [commands](via.md#commands), each look at the clipboard starts a process,
about 30 times a second, also if nothing happens for hours. With `--max-poll 1`, clipstream does that less and less often
while nothing is sent or received: after 2 s it starts to wait longer, and after 20 s it looks once a second.

- As soon as there is something to send or something arrives, it looks as often as before. So only the first thing that
  the other side sends after a while is noticed later, by up to the time you give, and so is an answer that takes long.
- The delay comes from the side that has the option. What that side sends isn't delayed.
- The other side may send that first frame two or three times until it is noticed.
- It never waits longer than an eighth of `--idle-timeout`. But it doesn't know that of the other side: if you lower it
  there, keep it at eight times this one's `--max-poll` or more, or that side may take this one for lost.
- It makes it more likely that a restart of the other side is noticed late. A side that is stopped says goodbye, but that
  stays on the clipboard for only about a second if it is started again at once. If this side doesn't look in that time,
  it takes about 25 s to notice, as if the other had been killed. In our tests, that happened with 2, but not with 1 or
  less. Nothing is lost.
- The other side takes the late answers for a slow link. So it also waits longer before it repeats a frame that was lost,
  by up to a few seconds, until some answers have come at the usual speed.
- It isn't the same as [`--keep-copy`](forward.md#copying-and-pasting-meanwhile), which leaves alone what you copy.

It helps most for a `forward` that is idle for long. For a transfer it makes no difference. On Windows, macOS and most of Wayland, and
for files, a look costs almost nothing, so there is little to gain.

## Several connections

With [`forward`](forward.md), all connections share this speed, and take turns. As the clipboard carries
everything in order, it also matters how much is waiting already. So `forward` queues nothing: it chooses what to
send while a frame is being filled. A small request then only waits for the frame that is on its way. In the same
model, at 50 ms per operation:

| next to a stream that sends all it can | small request, there and back | speed of that stream |
|---|---:|---:|
| incompressible | ~0.5 s | ~0.9 MiB/s |
| source code | ~0.4 s | ~3.6 MiB/s |

On its own, such a request takes about 0.2 s. With the connection's buffer of 8 MiB full, it would be about 9 s
for incompressible data. The benchmark calls these `mux-random` and `mux-source`.

## Choosing `--mtu`

The model charges the same time for any frame size. A real clipboard takes longer for a larger one,
and may refuse it, so expect less than this from a large `--mtu` and try it on your link first.

The text on the clipboard is a third larger than the MTU. If your link has a limit:

| the link takes | use at most |
|---|---|
| 1 MiB of text, as RDP between `xrdp` and FreeRDP | `--mtu 700` |
| about 100 KB, as Windows Cloud Clipboard | `--mtu 70` |

If the data is compressed already, such as videos or zip files, `--no-compress` saves the CPU time
of trying.
