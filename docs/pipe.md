# Connecting programs

`pipe` connects its standard input and output to those of a `pipe` on the other side, both ways at
once and as the bytes come, like netcat:

```bash
# one side (start first; waits until the other side connects)
clipstream pipe --listen | psql mydb

# the other side (gives up after 30 s if nobody listens)
pg_dump mydb | clipstream pipe
```

It carries one connection. For programs that open several, use [`forward`](forward.md).

It takes the same [options](usage.md#options) as `send` and `recv`, apart from `--role` and
`--dest`.

## In scripts

- **Each direction ends on its own**, so a program can answer after it has seen the end of its
  input. If standard input is a terminal, `pipe` ends when the other side does; elsewhere, add
  `</dev/null` if there is nothing to send.
- **Check for failures.** If the connection fails, `pipe` exits with status 1, but the program
  reading from it only sees its input end. Use `set -o pipefail`.
- **Exit status 0** means that the other `pipe` has the data, not that it could write it or that the
  program behind it accepted it. Only both sides' status tells.
- **If the program feeding `pipe` fails**, the other side just sees the data end.
- **Ctrl+C** ends the whole pipeline. The other side then sees an error, not the end of the data. On Windows, `pipe`
  may hear of Ctrl+C later than of the end of its input. It waits a moment for that, but on a very busy machine
  the other side could still take what has arrived for everything.
- **Passwords:** `--ask-password` needs a terminal. Elsewhere, set `CLIPSTREAM_PASSWORD`.

## SSH

SSH can run through it, if the other machine has an SSH server. Its `-L`, `-R` and `-D` then forward ports as
well. On the other machine, connect a listener to the server, for example with `socat`:

```bash
socat -t60 EXEC:"clipstream pipe --listen" TCP:localhost:22           # other machine
ssh -C -o ProxyCommand="clipstream pipe" user@other-machine
```

The listener serves one connection.

`socat` is not suited to every server: it stops `pipe` as soon as both sides have ended, so the end
of an answer can be cut off. The other side then fails with an error.
