# Forwarding ports

`forward` lets programs on one machine connect to services that the other machine can reach. Many
connections share the clipboard, so it also works for programs that open several: browsers, database
clients, `git` over HTTP, `pip` and `npm` through a proxy.

If one of the machines has an SSH server, use [SSH over `pipe`](pipe.md#ssh) instead. Its `-L`, `-R` and
`-D` do the same, with audited encryption and a login. `forward` is for when neither has one.

```bash
# the side that can reach the services (start first; waits until the other side connects)
clipstream forward --listen --allow localhost:80 --allow db:5432

# the side with the browser or the database client
clipstream forward -L 8080:localhost:80 -L 5432:db:5432
```

Now `http://localhost:8080` on the second machine is port 80 of the first.

| option | meaning |
|---|---|
| `-L PORT:HOST:PORT` | listen on the first port, and connect whoever connects there to that host and port, as seen from the other side |
| `-D PORT` | run a [SOCKS proxy](#as-a-proxy) on this port |
| `--allow HOST:PORT` | let the other side connect to this target. Host and port can be [patterns](#what-to-allow) |
| `--allow-all` | let the other side connect to anything this machine can reach |
| `--keep-copy S` | leave [what you copy](#copying-and-pasting-meanwhile) on the clipboard for this many seconds. Default 600; `0` = don't, `none` = no limit |
| `--listen` | wait for the other side, which must run without it |

- All but `--listen` can be given on either side, or on both. `-L`, `-D` and `--allow` can be given more than
  once. The [options](usage.md#options) of `pipe` work too.
- An IPv6 address needs brackets: `-L 8080:[::1]:80`.
- `-L` and `-D` listen on `127.0.0.1` only. That still includes other users of the same machine.
- Programs are refused until the other side is connected. On macOS they wait for it instead.
- `forward` runs until you stop it with Ctrl+C on either side. Meanwhile you can [copy and
  paste](#copying-and-pasting-meanwhile), but only while nothing is being transferred.

## As a proxy

With `-D`, the program names the target of each connection, so you don't have to list them:

```bash
clipstream forward --listen --allow '*:443' --ask-password   # one side
clipstream forward -D 1080 --ask-password                    # the other

curl --proxy socks5h://127.0.0.1:1080 https://example.com
```

- It speaks SOCKS5, without a password and only for outgoing TCP connections (`CONNECT`).
- Names are looked up on the other side, if the program lets the proxy do that: use `socks5h://` rather than
  `socks5://` in curl, and "Proxy DNS when using SOCKS v5" in Firefox.
- A new connection takes one clipboard round trip longer than with `-L`, as the program has to be told first
  whether it worked.

## What to allow

Nothing is allowed unless you say so, on the side that connects to the target.

| pattern | allows |
|---|---|
| `localhost:*` | any port of that machine, under that name |
| `*:443` | port 443 of any host |
| `*.corp.example:443` | port 443 of hosts within that domain, but not of `corp.example` itself |

- `*` stands for any port, any host, or the first labels of a host name. There are no other wildcards.
  Quote it, as some shells expand it.
- Patterns are compared with the host that was **asked for**, not with the address it has. So `*:443` includes
  hosts in your internal network and this machine itself, and `localhost:*` doesn't include `127.0.0.1`.
- With `--allow-all`, or `'*:*'`, whoever is on the other side can use everything that this machine can reach,
  also services that only listen on `localhost` because they have no password. Without a password for
  clipstream, that is [any program that can use the clipboard](security.md#forwarded-ports).

Each target is logged when it is opened or refused.

## Copying and pasting meanwhile

What you copy stays on the clipboard for 10 minutes, unless a program sends or receives something, which replaces
it. The time starts again whenever you copy something else.

Normally `forward` checks every 10 s that the other side is still there, which replaces what is on the clipboard. While
it leaves your copy alone, it can't. So **a lost connection may only be noticed about 11 minutes after you last copied
something**, and until then, a program that waits for an answer just goes on waiting. As soon as a program sends
something, the usual `--idle-timeout` applies.

You can change the time with `--keep-copy`, in seconds. If the two sides differ, the shorter time counts.

- `--keep-copy 0` replaces what you copy at the next check, and notices a lost connection within a minute.
- `--keep-copy none` has no limit. Then a lost connection may go unnoticed until a program sends something.

What you copy can still be lost early:

- if you copy at the very moment of a check. Then just copy it again.
- within about 10 s if it doesn't reach the other machine's clipboard, such as an image over a link that only passes on
  text.

A program that keeps changing or clearing the clipboard counts as you copying, again and again. While it does, a lost
connection may go unnoticed until a program sends something; use `--keep-copy 0` then.

Copying the same thing again doesn't start the time again. On Windows, macOS and [most of
Wayland](usage.md#installing), an empty clipboard counts as something copied. On X11 and GNOME, the first request
after you have copied something large can take about half a second longer.

This is only about what is written to the clipboard. To also look at it less often while nothing happens, use
[`--max-poll`](performance.md#adaptive-polling).

## What to expect

- **Speed.** All connections share the [speed of the clipboard](performance.md). A small request takes at least
  a round trip, about 0.2 s if each clipboard access takes 50 ms, and about 0.4 s
  [next to a large download](performance.md#several-connections).
- **Broken connections stay broken.** If a service, a program or clipstream itself breaks off, the program at
  the other end sees its connection reset, not just ended. So it can't take a part for the whole. Before that,
  it still gets what `forward` has received for it, unless clipstream itself has ended, or nothing moves
  for 5 s: because the program doesn't read, or the clipboard is that slow.
  There are two rare exceptions, in which it is as with a direct connection:
  - On macOS, if clipstream is killed at the very moment it accepts a program, that can see an end without any data.
  - If a program that uses `-D` gives up at the very moment it is connected, the service can see an end after
    whatever the program had sent already.
- **A service that closes early can lose its answer.** If it closes the connection while the program is
  still sending, its machine drops whatever part of the answer `forward` hasn't read yet. Answers of up to
  about 100 KB usually arrive whole. Of a larger one the program may only get the start, and then a reset. That can
  happen without `forward` too, but the clipboard is slower, so here it is more likely. If the service
  closes without having read the whole request, the limit is lower, with or without `forward`: short
  error messages usually arrive, large answers don't. On Windows even short ones can get lost, as it drops
  what a program hasn't read yet when a connection is reset.
- **At most 256 connections** at a time in each direction. More wait until others end.
- Both sides must run `forward`. With `pipe`, `send` or `recv` on the other side, it
  [is refused](troubleshooting.md#the-commands-dont-fit-together).
