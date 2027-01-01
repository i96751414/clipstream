# Library

```python
from clipstream import Connection, get_backend

with get_backend() as clipboard, Connection(clipboard, active=True) as conn:
    conn.connect()       # the other side uses active=False
    conn.send(b"hello")  # socket-like, thread-safe, reliable, ordered
    data = conn.recv()   # b"" at the end of the stream
```

Leaving the block closes the connection, and raises if delivery isn't confirmed. An exception inside
it aborts the connection instead, so the peer can't take a partial stream for a complete one.

That also closes the clipboard. Without `with`, call its `close()` when you are done, or at the latest before your
program ends. On most [Wayland](usage.md#installing) desktops, what was written last is gone otherwise, and the other
side may miss the end of the connection. If it is still on the clipboard, a process [stays
behind](troubleshooting.md#windows-flicker-or-lose-the-focus) to serve it. Elsewhere, `close()` does nothing. If you
forget it, clipstream tries it as your program ends, but not every version of Python allows that then, nor does it
happen in each process of `multiprocessing`.

On those Wayland desktops, `get_backend()` returns the same object each time, as it has a thread. Several connections
may use it, and it can be used again after `close()`.

## `Connection`

| method | what it does |
|---|---|
| `connect(timeout=30)` | wait for the handshake |
| `send(data, timeout=None)` | queue data, blocking while the send buffer is full. See [errors](#errors) for timeouts |
| `recv(n=None, timeout=None)` | up to `n` bytes, or all there are; `b""` only at the end of the stream |
| `recv_exact(n, timeout=None)` | exactly `n` bytes, or fewer if the stream ends first |
| `send_eof()` | end our stream, without waiting |
| `wait_sent(timeout=None)` | wait until the peer has acknowledged all of it; `False` on timeout |
| `close(timeout=None)` | both of these: end our stream and confirm delivery. Receiving still works |
| `shutdown(timeout=5)` | stop. After `close()`, first wait for the peer to close too |
| `abort(reason)` | drop the connection and tell the peer why |
| `bytes_acked` | how much the peer has confirmed |

Without `with`, call `close()` and then `shutdown()`, or `abort()` on failure.

If your program can be stopped with Ctrl+C and the peer has to hear of it every time, use the connection in a thread
of its own, and let the main thread only wait and then call `abort()`. Python raises `KeyboardInterrupt` in the main
thread at any point. If that is just as the connection takes a lock, the lock stays taken, and the peer only notices
once its `idle_timeout` is over, if it has one. The command line does this too: see `_Work` in
[`cli.py`](../clipstream/cli.py).

`Connection(..., password=b"...")` encrypts. The other arguments, such as `mtu` and `max_mtu` (here in bytes), `poll`,
`max_poll` and `idle_timeout`, are described in the docstring in [`stream.py`](../clipstream/stream.py).

So that nobody connects two programs that don't fit, give each a name: with `service="backup"` and
`expects="restore"` on one side, and the reverse on the other. A peer with another name is refused and told why.
If the passive side does that, it goes on waiting. A peer that gives no name is accepted.

An idle connection still writes to the clipboard every 10 s or so, to see if the peer is there. With
`keep_copy=600` on both sides, it leaves alone what a user copies, for up to 10 minutes. But then a lost peer goes
unnoticed for so much longer, also while you wait for its answer, unless you send something.

## Several streams

`Mux` runs many independent streams over one connection, each with its own end, errors and flow control. Both
sides need one, and either can open streams. What `target` means is up to you:

```python
from clipstream import Mux

with Mux(conn) as mux:                 # after conn.connect()
    stream = mux.open(b"greeting")     # doesn't wait for an answer
    stream.send(b"hello")
    stream.send_eof()
    data = stream.recv()               # b"" at the end of the stream

with Mux(conn) as mux:                 # the other side
    while stream := mux.accept():      # None once the other side has closed its Mux
        stream.confirm()               # or refuse it: stream.reset("no such thing")
        ...
```

Use a thread for each stream, as `recv` and `send` block; `send` does so when the peer doesn't keep up with this
stream. `reset(reason, code)` drops one stream. The peer then gets a `StreamError` with both, never a fake end. If it
should first get all that was sent, add `patience=10`: then give up only if it takes none of it for so many seconds.

Read each stream to its end, or `reset` it: until then, what is left takes up memory that others could use.

Leaving the block resets the streams that haven't been ended by both sides, and ends the connection's
stream, so first wait for what you still need, for example with `stream.wait_ended()`. Leaving raises if
the other side has left before all was sent. As with a socket, only an answer proves that the program there
has read it. While a connection has a `Mux`, its own `send` fails. Closing it is still up to you. The format is described in
[`mux.py`](../clipstream/mux.py).

## Errors

- `ConnectionTimeout`: the time was up. The connection stays usable. After `send`, its `sent` says how many bytes
  were queued and will still be delivered: go on after those.
- `ConnectionError`: the connection was lost or aborted. You never get a fake end of the stream
  instead.
- `StreamError`: a stream of a `Mux` was refused, reset or lost, a `ConnectionError` too.
- `TransportError`: there is no usable clipboard, from `get_backend()`. Or what was written last can't stay on it,
  from its `close()` or the end of its `with` block. The connection inside may still have ended well.

`ConnectionTimeout` is a `ConnectionError`. Mind that the latter is clipstream's own, not Python's
built-in exception of that name: import it from `clipstream`.

## Logging

The library prints nothing. Every frame is logged to the `clipstream` logger of Python's `logging`,
at level `DEBUG`.

## Without a clipboard

A `Transport` is anything that holds one value at a time. `InMemoryTransport` is one for tests:

```python
import threading
from clipstream import Connection, InMemoryTransport, SharedSlot

slot = SharedSlot()

def serve():
    with Connection(InMemoryTransport(slot), active=False) as conn:
        conn.connect()
        while data := conn.recv():
            conn.send(data.upper())

server = threading.Thread(target=serve)
server.start()
with Connection(InMemoryTransport(slot), active=True) as conn:
    conn.connect()
    conn.send(b"hello")
    print(conn.recv_exact(5))  # b'HELLO'
server.join()
```

`ViaTransport` is one for [a file or commands](via.md). Pass its `poll` on to the connection:

```python
from clipstream import Connection, ViaTransport

# Or give it two addresses, to read from and to write to.
with ViaTransport("file:/shared/slot") as slot, Connection(slot, active=True, poll=slot.poll) as conn:
    ...
```

Without `with`, call its `close()` when you are done: with commands, one that hangs would be left behind.

For your own, subclass `Transport` and implement `read(n)`, `write(data)` and, if there is a cheap way
to tell that the content has changed, `token()`. If it reads one place and writes another, set `same_slot = False`.
`read(n)` returns at most the first `n` bytes, always from the beginning, and `read()` all of them. If yours can, load
only those: someone may have copied something huge.

Both work with `bytes`, stored and returned as they are. They can have any value, unless you say that yours only holds
ASCII text:

```python
from clipstream import Holds, Transport

class TextTransport(Transport):
    holds = Holds.ASCII

    def read(self, n=None):
        text = my_store.get()       # None if it can't be read now, "" if it surely holds nothing
        return None if text is None else text.encode("utf-8", "replace")[:n]

    def write(self, data):
        my_store.set(data.decode())
```

One that wraps another has to pass on its `holds` and `same_slot`. Without `holds`, a clipboard would get bytes that
aren't text: on Windows the connection fails at once, and elsewhere it may work only until something changes them.

The docstring of
[`transport.py`](../clipstream/transport.py) says what each has to return, and which errors to raise.
