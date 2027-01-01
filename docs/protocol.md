# Protocol

The clipboard holds **exactly one value**, and every write **replaces** it. Unlike a real link, there
is never more than one frame in flight. Anyone may overwrite it at any time, sync tools may skip a
value, and nobody tells the writer. This page describes how to get a reliable, full-duplex stream out
of that.

## One transfer

<p align="center">
  <img src="assets/frames.svg" alt="Two terminals with a clipboard between them. One sends a folder, the other receives it, and every frame replaces the previous one on the clipboard." width="100%">
</p>

The timing and frames come from a real run, with a file in place of the clipboard and 50 ms for each
read or write. A shorter one looks like this:

```mermaid
sequenceDiagram
    participant S as sender (active)
    participant R as receiver (passive)
    S->>R: SYN
    R->>S: SYN + ACK
    S->>R: DATA 0 (completes the handshake)
    R->>S: ACK 1
    S->>R: DATA 1 + FIN
    R->>S: ACK 2 + FIN
    S->>R: ACK 1
```

Each arrow is one frame, written to the clipboard by one side and read from it by the other. It
replaces the frame before it. Segments are numbered from 0, and an ACK names the *next* one expected.

In the picture, the numbers go up in fours: a segment has up to 64 KiB, and a full frame has 256 KiB at first, so it
holds four. After `DATA 0–3`, `ACK 4` says that all before 4 have arrived.

## The ideas

**Stop and wait.** Each direction has at most one unacknowledged frame: a window of 1, which the
single slot forces. It holds one or more segments, the numbered pieces that the stream is cut into.

**Piggybacking.** Every frame carries all its sender still has to say: its unacknowledged segments
**and** a cumulative ACK of the other direction. So a newer frame always contains what matters of its
sender's previous one, and overwriting that loses nothing. This also gives full duplex. An ACK waits up
to 10 ms, or a quarter of a round trip, for the app's answer, if it tends to give one or the peer has ended its
stream, so that both fit in one frame. Once it has answered, the ACK goes. With [`forward`](forward.md), that is
decided for each connection: others may only listen. What isn't worth a frame, such as room for more data while there
is enough, or that a connection was accepted, goes along with the next data: alone in a frame, even in that of an ACK,
it would be in the way of an answer. Duplicates are acknowledged again, never delivered again.

<p align="center">
  <img src="assets/piggybacking.svg" alt="Two peers and a clipboard that holds one frame. Each frame carries a data segment and an ACK of the other direction, so a newer frame contains what still matters of the one it replaces. An ACK waits briefly for the app's answer, and a duplicate is acknowledged again but not delivered." width="100%">
</p>

**Retransmission.** An unacknowledged frame is sent again after a timeout derived from the measured
round trip, with exponential backoff and jitter, so that two waiting peers don't keep colliding.

**Frames of any size.** Larger ones are faster, but links have limits that nobody tells us. A segment never changes
once it has been sent, as the peer may have it although its ACK was lost. But a frame can be repeated with fewer of
them. [Below](#the-size-of-a-frame) is how that is used.

**Numbered transmissions.** Every frame a peer writes has a new number. That keeps round-trip samples
exact, exposes old frames, and makes retransmissions distinct, so that sync tools don't skip them
as unchanged.

**Flow control.** A receiver with 8 MiB of unread data asks the sender to pause. If that goes on sending, what
it sends is neither taken nor acknowledged.

## Wire format

`frame.py` packs a binary header, the payload and a checksum, encrypts them if there is a
[password](security.md). `encoding.py` turns the length of that packet (4 bytes) and the packet into what the place we
write to can hold, after a tag that says how:

| tag | what follows | written to what can hold |
|---|---|---|
| `CS1:R:` | length and packet as they are | any bytes: files |
| `CS1:B:` | base64 of them | ASCII text: clipboards and [commands](via.md#commands) |

A transport only says what it can hold. To read, only the tag counts, as one side may use a file and the other
commands for the same place. The tag also lets a peer cheaply reject foreign content, such as someone's Ctrl+C,
without decoding it. Some tools add a line end. The length shows where the packet ends, as its last byte may look like
one too.

The packet:

| field | bytes | meaning |
|---|---:|---|
| `magic` | 4 | `CST1` |
| `version` | 1 | protocol version |
| `flags` | 1 | see below |
| `src` | 1 | role of the sender: 0 = active, 1 = passive. So a peer never mistakes its own frame for the other's |
| `session` | 8 | connection id: one half chosen by each side |
| `seq` | 4 | number of the first segment carried here |
| `ack` | 4 | the next segment expected from the peer |
| `tx` | 4 | transmission counter, unique per frame a peer writes |
| `echo` | 4 | `tx` of the newest frame received from the peer |
| `length` | 4 | length of the payload |
| `payload` | `length` | with `DATA`, the segments; with `SYN`, options; with `RST`, the reason |
| `crc` | 4 | CRC-32 of everything above |

All numbers are big-endian.

Segments have consecutive numbers. For each, the payload holds 1 byte that is 1 if the segment is compressed with zlib,
and otherwise 0, its length (4 bytes), and the segment. There are at most 2048 in a frame, and they may decompress to
65 MiB at most. The end of a stream is a segment too, which may be empty.

The payload of a SYN holds options: for each a number (1 byte), a length (2 bytes) and a value. An option that is
unknown is ignored, so more can be added without a new protocol version.

| option | meaning |
|---:|---|
| 1 | name of what the app does, such as `send` or `pipe`. A side that expects another refuses to connect |
| 2 | for how many seconds this side leaves foreign content alone while idle (8 bytes, a double). The shorter time of both sides counts, and none if one doesn't give it. See [below](#sharing-the-clipboard-while-idle) |

| flag | meaning |
|---|---|
| `SYN` | handshake; the payload holds options |
| `ACK` | `ack` is meaningful; set on all but the first SYN |
| `DATA` | carries segments |
| `FIN` | the last of these segments is the last of the stream |
| `RST` | abort; the payload may hold the reason |
| `HUNG` | reading one of your frames hung: leave [more time](#quick-successions) between them. Sent until a frame with it was received |
| `PING` | please answer with any frame |
| `HOLD` | the receive buffer is full: send no new data. It wouldn't be accepted |

Both ends must run the same protocol version. The tag says which, so that a peer with another one can be told so, even
if it uses a password.

## Connecting

```mermaid
stateDiagram-v2
    [*] --> SYN_SENT: active
    [*] --> LISTEN: passive
    LISTEN --> SYN_RCVD: SYN
    SYN_SENT --> ESTABLISHED: SYN + ACK
    SYN_RCVD --> ESTABLISHED: any answer to our SYN + ACK
    ESTABLISHED --> CLOSED: both streams delivered
    CLOSED --> [*]
```

Both sides contribute to the session id. The passive side reports a connection only after the peer has
answered it, so frames left on the clipboard by an earlier run can't connect to it. At worst it answers
one for 30 s. If the options of a SYN don't fit, it answers with RST and goes on listening, for the same reason. The
last ACK of the handshake also waits as long, to carry the first data.

## Closing

FIN is numbered like data, so the end of a stream is delivered as reliably as the rest. The side that
sent the last ACK lingers about a second in case it got lost, or up to 5 s if the other keeps retrying.

`send` succeeds only after the receiver has extracted everything. In the last frame, `recv` tells it what it has
left out, even if that is nothing. Without this, `send` fails.

## The size of a frame

A segment has up to 64 KiB, after compression. As text that is 88 KB, which even Windows' Cloud Clipboard takes. How
many go in a frame is up to its sender. Each direction starts with 256 KiB and adapts on its own:

| what happens | the next frames have |
|---|---|
| a frame isn't answered in time, twice in a row | one segment. Once those arrive, the size doubles with each, up to what it was before. If that happens again before one of that size has arrived, half of what failed is the most: the link has a limit |
| six times in a row, that goes for a frame of a size that used to arrive | half as much at most: the link now takes less than before |
| 10 s were spent on full frames, each answered within 1 s | twice as much, up to 4 MiB |
| ... and such a larger one isn't answered in time | the size from before, for good |
| ... or two of them take over 2 s | the same |
| ... or show that it is less than 20% faster | the size from before. It may have been chance, so the larger one is tried again after 20 s of full frames, then 40 s, and so on |
| with `forward`, something small shared a frame with a lot of other data | the first size, at most, and at most 40% as much data before compression. The 10 s start over |

- The segments that are left out of a frame stay queued until those before them are acknowledged. If the larger frame
  has arrived after all, its ACK covers them too.
- Over RDP, reading a text that is too large hangs for 5 s. That is why larger sizes are only tried in long transfers,
  and never again after one didn't arrive.
- A frame counts as not answered once its time is up, even if it was written again meanwhile because foreign content
  had replaced it. After a quiet time it has up to 2 s more, as the other side may [look less
  often](#looking-less-often).
- A large frame may take longer than those before, so it also gets more time before it is repeated.
- `--mtu` sets the size to start with, and `--max-mtu` how far it may grow. With `--mtu` alone, it doesn't grow. It
  can still get smaller, if it is over 64 KiB.

## When things go wrong

| what happens | what clipstream does |
|---|---|
| foreign content replaces a frame | writes it again at once. If that goes on and the peer is silent, it pauses before each rewrite, up to `--rewrite-pause` |
| the clipboard is busy | retries for 15 s before giving up |
| an error, or Ctrl+C | tells the other side, with the reason (RST) |
| the peer vanishes | gives up after `--idle-timeout`. Idle connections are probed, so that they aren't mistaken for dead ones, [unless they yield](#sharing-the-clipboard-while-idle) |
| someone else asks to connect | asks the peer whether it is still there, and only gives up if it stays silent for about 20 s, or longer on a slow link: it has probably restarted |

### Sharing the clipboard while idle

An idle connection is probed about every 10 s, and that would replace whatever the user has copied. `forward` may be
idle for hours, so there both sides yield, if both give option 2. While foreign content is on the clipboard and nothing
is left to send, a side neither probes nor counts how long the peer has been silent. It does so until the content has
been there for `--keep-copy`, 10 minutes by default, or the shorter time of the two sides. Then, or once it has
something to send or a frame is back on the clipboard, the peer has the full `--idle-timeout` to say something.

- A probe is always answered: if there are two clipboards, what was copied may have reached only one of them.
- If the clipboard can't be read, as when the program that owns the content hangs, a side doesn't yield. A probe then
  replaces the content, or the clipboard would stay unusable until the connection fails.
- A lost peer goes unnoticed for that much longer, whatever the reason. The other commands would keep the user waiting
  for the rest of the data, so they don't yield.
- Neither does a connection of which one side has ended its stream, as the other may be waited for.
- Without a change counter, as on X11 and GNOME, foreign content is read at every poll. While yielding, a side pauses five times
  as long as that takes, up to half a second, or a large image would keep both machines busy.

### Looking less often

With `--max-poll`, a side that has nothing to do pauses for a 20th of the time that this has been so, once that is over 2 s.
There is something to do if data was queued or received, if a full side has room again, or if an answer is due. A SYN
that was answered but led to nothing for 30 s doesn't count: it was probably left by an earlier run. Checking whether
the peer is still there doesn't count, or the pause would never get long. Neither side has to know what the other
does: a frame that is noticed late looks like one that was lost, and is repeated. The pause is at most 2 s, and at most
an eighth of the side's idle timeout.

### Quick successions

Over RDP, a text is only fetched when a program asks for it. If it is replaced meanwhile, the read can hang until it is
given up after 5 s. So a frame that the peer hasn't read yet is left alone for as long as we wait between two looks
at the clipboard, 30 ms at most, unless it has to be repeated. That is enough between `xrdp` and FreeRDP on the same
machine.

Over a network it isn't: with 5 ms in each direction, some 40% of the requests hung. Only the side that reads can
tell that a read hung. It says so in its frames, and from then on both leave half a round trip more, and again if that
wasn't enough, up to a whole one. As long as only the handshake was measured, they double the time instead, as that
takes as long as the peer needs to start. An answer that came late because of a hung read isn't measured at all: neither
for the round trip nor for the size of the frames.

Both can also write at the same moment. Then each has announced a text and waits for that of the other, so both hang,
and give up at the same moment too. So that it doesn't happen again and again, the active side then writes its frame
again at once. The passive side leaves the clipboard alone for a round trip, 0.3 s at least: it would only find the text
that has just hung. Such a hang still costs 5 s now and then if both sides send at will.

## In the code

| | |
|---|---|
| [`encoding.py`](../clipstream/encoding.py) | how a packet is stored: raw or as base64 |
| [`frame.py`](../clipstream/frame.py) | the wire format of a packet |
| [`protocol.py`](../clipstream/protocol.py) | the state machine: what a frame means, what to write next |
| [`timer.py`](../clipstream/timer.py) | when to retransmit |
| [`sizing.py`](../clipstream/sizing.py) | how much to put in a frame |
| [`pacing.py`](../clipstream/pacing.py) | when to hold a frame back for a moment, and when to look less often |
| [`stream.py`](../clipstream/stream.py) | `Connection`, which runs it all in a thread |

[Performance](performance.md) covers what the single slot means for the speed.
