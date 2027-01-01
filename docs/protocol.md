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

## The ideas

**Stop and wait.** Each direction has at most one unacknowledged segment: a window of 1, which the
single slot forces.

**Piggybacking.** Every frame carries all its sender still has to say: its unacknowledged segment
**and** a cumulative ACK of the other direction. So a newer frame always contains what matters of its
sender's previous one, and overwriting that loses nothing. This also gives full duplex. An ACK waits up
to 10 ms for the app's answer, if it tends to give one or the peer has ended its stream, so that both
fit in one frame. Duplicates are acknowledged again, never delivered again.

<p align="center">
  <img src="assets/piggybacking.svg" alt="Two peers and a clipboard that holds one frame. Each frame carries a data segment and an ACK of the other direction, so a newer frame contains what still matters of the one it replaces. An ACK waits briefly for the app's answer, and a duplicate is acknowledged again but not delivered." width="100%">
</p>

**Retransmission.** An unacknowledged segment is sent again after a timeout derived from the measured
round trip, with exponential backoff and jitter, so that two waiting peers don't keep colliding.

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
| `seq` | 4 | number of the segment carried here |
| `ack` | 4 | the next segment expected from the peer |
| `tx` | 4 | transmission counter, unique per frame a peer writes |
| `echo` | 4 | `tx` of the newest frame received from the peer |
| `length` | 4 | length of the payload |
| `payload` | `length` | the segment, compressed if `ZLIB` is set |
| `crc` | 4 | CRC-32 of everything above |

All numbers are big-endian.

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
| `DATA` | carries a segment |
| `FIN` | this segment is the last of the stream |
| `RST` | abort; the payload may hold the reason |
| `ZLIB` | the payload is compressed |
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
last ACK of the handshake also waits up to 10 ms, to carry the first data.

## Closing

FIN is numbered like data, so the end of a stream is delivered as reliably as the rest. The side that
sent the last ACK lingers about a second in case it got lost, or up to 5 s if the other keeps retrying.

`send` succeeds only after the receiver has extracted everything. In the last frame, `recv` tells it what it has
left out, even if that is nothing. Without this, `send` fails.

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
does: a frame that is noticed late looks like one that was lost, and is repeated. The pause is at most 2 s, as the
peer takes a frame that needs over 3 s for [one that got stuck](#quick-successions), and at most an eighth of the
side's idle timeout.

### Quick successions

Over RDP, reading the clipboard can hang for seconds if the text changes again before it has arrived. If
data written within a round trip of another frame takes far longer than usual to be read (over 3 s and
four round trips), that has probably happened, unless the last three such frames arrived in time. From
then on, they are kept half a round trip apart, and more if that wasn't enough. So a connection over which
requests are answered usually stalls only once or twice; with both sides sending at will, it can still
happen now and then.

## In the code

| | |
|---|---|
| [`encoding.py`](../clipstream/encoding.py) | how a packet is stored: raw or as base64 |
| [`frame.py`](../clipstream/frame.py) | the wire format of a packet |
| [`protocol.py`](../clipstream/protocol.py) | the state machine: what a frame means, what to write next |
| [`timer.py`](../clipstream/timer.py) | when to retransmit |
| [`pacing.py`](../clipstream/pacing.py) | when to hold a frame back for a moment, and when to look less often |
| [`stream.py`](../clipstream/stream.py) | `Connection`, which runs it all in a thread |

[Performance](performance.md) covers what the single slot means for the speed.
