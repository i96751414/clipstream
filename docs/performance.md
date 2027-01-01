# Performance

The clipboard holds exactly one value, and every write replaces it. So there is never more than one
frame on its way, and a sliding window is impossible:

> throughput ≈ data per frame / round trip

clipstream can't shorten the round trip of your clipboard, so it does the rest:

1. **Big frames.** Fewer round trips. They start with 256 KiB, and a long transfer tries
   [larger ones](#choosing---mtu).
2. **Compression.** More useful bytes per frame, with zlib, and only kept where it shrinks the data.
   The frame size is that of the *compressed* data. A frame takes in data until it is full, or has
   about 4 MiB of input, and is prepared while the previous one awaits its acknowledgement.
3. **Cheap polling.** Windows and macOS have a change counter (`GetClipboardSequenceNumber()`,
   `NSPasteboard.changeCount`), and most Wayland compositors tell us of each change. That lets a
   peer notice that nothing has changed without reading the clipboard, so it can look every 5 ms, or
   as often as Windows' timers allow, which may be every 15 ms. On X11 and GNOME it has to read the
   content, and does so every 30 ms.

## Measurements

These are for X11 and GNOME, and **modelled**: one shared slot where every clipboard read or write takes 50 or
100 ms, and 30 ms more for each MiB of text.

| data | frame size | 50 ms per op | 100 ms per op |
|---|---|---:|---:|
| incompressible | 256 KiB (default) | ~1.0 MiB/s | ~0.6 MiB/s |
| | it grows (default, 24 MiB of data) | ~1.3 MiB/s | ~0.9 MiB/s |
| | 1024 KiB (`--mtu 1024`) | ~2.9 MiB/s | ~1.7 MiB/s |
| source code | 256 KiB (default) | ~3.4 MiB/s | ~2.0 MiB/s |
| | it grows (default, 96 MiB of data) | ~5.0 MiB/s | ~3.8 MiB/s |
| | 1024 KiB (`--mtu 1024`) | ~9 MiB/s | ~5.5 MiB/s |

With polling every 5 ms, as on Windows, macOS and most of Wayland, it is about 10% more on average. How the polling of
both ends falls into step makes single figures up to 20% higher or lower.

They were measured by `python benchmarks/run.py --scale 4`, with `--mtu 1024` and `--op 100` for the
other rows and columns, on 8 MiB of random data and 16 MiB of source code, which is too little for the frames to
grow; the longer transfers by `--long`, with polling every 30 ms. Smaller transfers are somewhat slower. Connecting and
closing are not included; they add about 2 s to each transfer, and a password some 0.3 s more.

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
send while a frame is being filled. Most of a frame is compressed while the one before is on its way, but the last
part only once that has arrived, so that it can take what has come meanwhile. A small request then only waits for the
frame that is on its way: a connection that had nothing to send gets the first turn, once until all others had one. In
the same model, at 50 ms per operation:

| next to a stream that sends all it can | small request, there and back | speed of that stream |
|---|---:|---:|
| incompressible | ~0.4 s | ~1.0 MiB/s |
| source code | ~0.4 s | ~3.5 MiB/s |

On its own, such a request takes about 0.2 s. With the connection's buffer of 8 MiB full, it would be about 9 s
for incompressible data. The benchmark calls these `mux-random` and `mux-source`.

That is the frame on its way, the one with the request, and the answer, which goes along with the ACK of that. So an
ACK waits for it, up to 10 ms or a quarter of a round trip, but only for connections that usually are answered that
fast. It costs the other stream about 2% of its speed.

If a stream sends all it can for long, the frames [grow](#choosing---mtu). That makes it faster, but a small request
would wait for a larger frame. So they only grow while nothing small has to wait, and go back to the first size once
something has. The first request after a quiet time may still wait for a large one; `--max-mtu 256` on the side that
sends much avoids that too. With a larger `--mtu`, a request waits longer: some 0.5 s with 1 MiB. Meanwhile there is
less data in a frame that compresses well, some 1.6 MiB, as compressing and unpacking it takes time too.

## Choosing `--mtu`

By default, clipstream finds a size [on its own](protocol.md#the-size-of-a-frame). That takes time: it only tries a
larger one after 10 s of full frames, and if the link refuses that, it stalls for about 5 s, once. To choose yourself:

| | starts with | grows up to |
|---|---:|---:|
| by default | 256 KiB | 4096 KiB |
| `--mtu N` | N | N: it never grows |
| `--max-mtu N` | 256 KiB, or N if that is less | N |
| `--mtu N --max-mtu M` | N | M |

- So `--mtu 1024` is faster from the start, if the link takes it, and `--max-mtu 256` keeps to the default without
  trying more.
- It always sends less if frames don't arrive, down to 64 KiB, or to N if that is less.
- Each side only chooses for what it sends.

The text on the clipboard is a third larger than that. If your link has a limit:

| the link takes | use |
|---|---|
| 1 MiB of text, as RDP between `xrdp` and FreeRDP | `--mtu 700` |
| about 100 KB, as Windows Cloud Clipboard | `--mtu 70` |

If the data is compressed already, such as videos or zip files, `--no-compress` saves the CPU time
of trying.
