# Security

## Without a password

Frames are plain base64, or raw bytes in a file. Anything that can read the clipboard can read the data, and anything that
can write to it can interfere. That includes other programs on both machines, clipboard managers,
and whatever synchronises the clipboard between them.

## With a password

Use the same one on both sides:

```bash
clipstream recv --ask-password
clipstream send ./report.pdf --ask-password
```

or set `CLIPSTREAM_PASSWORD`. `--password PW` works too, but may show in the process list and your
shell's history.

Every frame is then encrypted and authenticated, using only Python's standard library:

| step | construction |
|---|---|
| key derivation | scrypt with N = 32768, r = 8 and p = 3, so 32 MiB of memory, and a random 16-byte salt for each side of each connection |
| encryption | XOR with a SHAKE-256 keystream, over the key and a random 16-byte nonce per frame |
| authentication | HMAC-SHA256 over nonce and ciphertext, cut to 16 bytes, checked before anything else |

> [!WARNING]
> This is **hand-rolled and unaudited**. It keeps out casual snoopers and accidental cross-talk, not
> a determined attacker. For strong confidentiality, encrypt the file with a tool you trust before
> sending it, or replace `Cipher` in [`secure.py`](../clipstream/secure.py) by AES-256-GCM of the
> `cryptography` package.

- Who has recorded a frame can try passwords on it, as fast as they can compute scrypt. So use a long random one.
- The salt goes with each frame. Making a key takes some 0.15 s, so connecting takes about 0.3 s longer. Whoever can
  write to the clipboard can make a side spend that again with each frame, but can disturb the connection in easier
  ways too.
- Python needs scrypt for it. Some builds lack that, as may systems in FIPS mode: then `--password` fails with an error.

## Without a clipboard

What applies to the clipboard applies to [a file or commands](via.md) too: whoever can read or write there can read
the data or interfere. For a file, that is everyone who gets into the folder, unless you restrict it. For a database, it is
all its users. So use a password, above all for [`forward`](#forwarded-ports).

- The last frame stays there. Synced folders and databases may keep older ones as well.
- `--password` and what you put into a `cmd:` may show in the process list. On most Wayland desktops, that may last until
  something else is copied, as [a process stays behind](troubleshooting.md#windows-flicker-or-lose-the-focus). It is a copy
  of the program, so what that had in memory, such as the password, stays there too.
- The commands are only those you give. Nothing that arrives gets into them.

## What arrives

The clipboard is untrusted input, so `recv` checks frames before using them and limits their size,
also after decompression. It reads at most 90 MiB of what is on the clipboard, though the program that
fetches it, such as `xclip` or `pbpaste`, may load all of it. Tar entries go through Python's `data` filter,
which rejects those that would write outside the destination. An archive that is damaged, or goes on after
its end, is an error.
`recv` also refuses what `send` never produces and could fill the memory: more than 256 KiB of long names
and the like for one entry, sparse files, and headers for the whole archive. It forgets files once they are
extracted. Only folders are remembered until the end: up to 256 MiB, enough for some 400,000 of them, unless you give
`--no-folder-limit`. But it doesn't limit how much is written to the disk. And without a password, whoever
can write to the clipboard can be the sender: look at what you received before you run it.

> [!WARNING]
> **That filter has holes in older versions of Python**, through which a crafted archive can write
> outside the destination: [CVE-2025-4517](https://nvd.nist.gov/vuln/detail/CVE-2025-4517) and others,
> fixed in 3.11.13, 3.12.11 and 3.13.4. Some Linux distributions have fixed older versions too. Without
> a password, `recv` prints a warning if it runs on a version without the fix. Then update Python, or only
> receive from a sender you trust, with a password.

## Forwarded ports

With [`forward`](forward.md), the other side can connect to what you `--allow`, from your machine and with
its access to the network. The services see those connections as yours.

- Without a password, **whoever can write to the clipboard can be the other side**, and connect to all you
  allow. So allow only what you need, and use a password. `--allow-all` without one prints a warning.
- Patterns are compared with the name that was asked for, not with its address: `*:443` includes internal
  hosts, and a name in an allowed domain can point anywhere.
- The ports of `-L` and `-D` can be used by every program and user on that machine, without a password.
- The other side can fill some of your memory with data that nobody reads: 256 KiB for each connection, of which
  there are at most 256 in each direction, and 64 MiB more in total. Connections that are over count too
  until their data has been read or dropped, which can double the first part. If the other side doesn't take
  what your services send, that is another 256 KiB for each connection, and again 64 MiB more in total. The
  system's own buffers for the connections come on top. Anything invalid ends the connection.

## A pasted clipstream

`clipstream bootstrap` puts a program on the clipboard, and you run what you paste. The checksum in it
only detects damage: whoever can change the clipboard can change both. If you don't trust everything
that can write to it, compare the script by other means with what `clipstream bootstrap --print`
writes on the machine it came from (the line ends may differ), or get clipstream another way.

## Policy

Getting files past a locked-down RDP or Citrix clipboard, or connecting a container that was cut off from the network
on purpose, may violate that system's policy. Make sure
you're allowed to.
