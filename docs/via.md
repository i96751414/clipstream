# Without a clipboard

clipstream can run over anything that holds one value which both sides can read and replace: a file in a
shared folder, or whatever two commands can get and set, such as a key in Redis. All of `send`, `recv`, `pipe` and
`forward` can do that, and no clipboard is needed or touched.

To just copy files, a shared folder doesn't need clipstream. But it turns that folder into a connection. So a
container without a network can reach what you allow, and nothing else:

```bash
# on the host
clipstream forward --listen --allow localhost:5432 --via file:/srv/slot-folder/slot --ask-password

# in the container, which has that folder as /shared
clipstream forward -L 5432:localhost:5432 --via file:/shared/slot --ask-password
```

If there is a stream already, as with SSH, `kubectl exec` or `adb`, use that instead.

| option | meaning |
|---|---|
| `--via file:PATH` | read and write this file |
| `--via-in KIND:...` | read here what the other side writes: `file:PATH`, or `cmd:COMMAND` for one that prints it |
| `--via-out KIND:...` | write here: `file:PATH`, or `cmd:COMMAND` for one that gets the text on standard input |
| `--via-token cmd:COMMAND` | [how to notice changes cheaply](#commands), if `--via-in` is a command |

`--via-in` and `--via-out` need each other, and can be of different kinds. The other side has to use the same place, but
may reach it in another way: one by a file, say, and the other by a command.

A file gets the bytes as they are. A command gets them as text (base64), a third larger, as many commands and databases
change or refuse other bytes. Each side understands both. So a command that reads what the other side writes to a
**file** has to print all bytes unchanged, as `cat` does. If yours can't, let the other side write with a command too.

## A file

- The folder must exist, the file doesn't have to. Give it a name of its own: clipstream refuses to start if the file
  holds anything but its own data, or if it can't read it to find out.
- Share **the folder**, not just the file: each write replaces the file by a new one. A container that only has the file
  mounted would keep the old one.
- The file stays when clipstream ends, with the last frame. Delete it when both sides have ended. If clipstream is
  killed, a `.NAME.*.tmp` next to it can stay as well.

### If the two sides are different users

That is common, as with root in a container. Both have to read the file, and write to the folder or the file:

| | |
|---|---|
| a new file | gets the usual permissions. Unless your umask is strict, others can read it if they get into the folder |
| a file that is there at the start | keeps its permissions and its group, and if one side is root, its owner. If you aren't in that group, the new file gets yours, and both groups only what all others were allowed too |
| the folder is writable for both | nothing else is needed, if the file's permissions let both read it whoever of them owns it, as each write can change the owner. It may be left from an earlier session |
| a folder like `/tmp`, where users can't replace each other's files, or one that only one side can write to | make the file first, and let both write to it: `touch slot; chmod 666 slot` |
| a strict umask on one side | the same, or the other side `can't read` it |

Access lists, as set with `setfacl`, are lost if they are on the file, and its group may then get what they allowed. Set
them on the folder, as a default for new files (`setfacl -d`).

If something is missing, clipstream says which file it can't read or write, and stops after 15 s.

Everyone who can read the file can read the data, and everyone who can write to it can interfere. So keep others out of
the folder, or [use a password](security.md#without-a-clipboard).

### Synced folders

With Dropbox, OneDrive, Syncthing and the like, each machine has a copy of its own. If both change it before they
are synced, such programs keep both and make conflict copies. So use a file for each direction, swapped on the other side:

```bash
clipstream recv --via-in file:slots/a --via-out file:slots/b      # on one side
clipstream send --via-in file:slots/b --via-out file:slots/a x    # on the other
```

This isn't faster than one file, and not needed for a folder that really is the same on both sides.

## Commands

```bash
clipstream recv --via-in "cmd:redis-cli get slot" --via-out "cmd:redis-cli -x set slot"
```

- They run without a shell. If you need one, for pipes or variables, start it: `"cmd:sh -c 'a | b'"`. On Windows the
  command gets the line as it is.
- If there is no value yet, the first should print nothing, and succeed.
- A line end after the content is ignored. Any other change to it makes the frame invalid.
- They have no terminal, so they can't ask for a password.
- If a command fails or takes longer than 5 s, clipstream tries again. After 15 s it gives up, with what the command said.
- One that takes too long is killed, with what it has started. On Windows only the command itself is. So if one hangs when
  you stop clipstream, that can take up to 5 s longer.
- A command that writes should replace the text as a whole. If the other side sees a part of it, that is noticed, but
  costs time.

clipstream runs the first command about 30 times a second, and gets the whole text each time. To do that less often while
nothing happens, use [`--max-poll 1`](performance.md#adaptive-polling); to do it less often all the time, a larger `--poll`,
which slows down transfers too.

If the text is expensive to get, let `--via-token` print something short that is different after every write, such as a version or a
counter:

```bash
clipstream recv --via-in "cmd:redis-cli get slot" --via-token "cmd:redis-cli get n" \
    --via-out "cmd:sh -c 'redis-cli -x set slot && redis-cli incr n'"
```

It has to change after the text does, not before. If it sometimes doesn't change, that costs time but loses nothing:
clipstream looks at the text every 2 s in any case.

## What it needs

- Room for about 240 characters, or 310 with a password. That works, but [large frames](performance.md#choosing---mtu)
  are what makes it fast.
- An answer within seconds.
- It may lose or replace values, as a clipboard does.

## Speed

On one Linux machine, for incompressible data and without a password:

| | `--mtu 256` | `--mtu 4096` |
|---|---:|---:|
| a file | ~38 MiB/s | ~280 MiB/s |
| commands that take no longer than starting them | ~5 MiB/s | ~50 MiB/s |
| ... that take 50 ms more | ~1.2 MiB/s | ~17 MiB/s |
| ... that take 500 ms more | ~0.14 MiB/s | ~2.3 MiB/s |

They were measured by `via-file` and `via-commands` of [the benchmark](development.md#benchmarks), with enough data to
fill many frames (up to 256 MiB), and no limit for size or bandwidth: a real network is slower. By default, it starts
with 256, and a long transfer tries up to 4096, unless a frame takes over a second. That is about four times as long
as a command, so if commands are slow, use a large `--mtu`, if the medium takes it.

## Where it has been tried

| | status |
|---|---|
| a file, on one machine | tested in CI on Linux, macOS and Windows |
| a container's volume, between Linux users, also without a network | checked by hand with Docker |
| Redis, with one key, and with two and a token | checked by hand, on one machine |
| shared folders of VMs, network drives, synced folders, other commands | **untested**: try a small file first |
