# Security

## Without a password

Frames are plain base64. Anything that can read the clipboard can read the data, and anything that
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
| key derivation | PBKDF2-HMAC-SHA256, 200,000 rounds, with a fixed salt |
| encryption | XOR with a SHAKE-256 keystream, over the key and a random 16-byte nonce per frame |
| authentication | HMAC-SHA256 over nonce and ciphertext, cut to 16 bytes, checked before anything else |

> [!WARNING]
> This is **hand-rolled and unaudited**. It keeps out casual snoopers and accidental cross-talk, not
> a determined attacker. For strong confidentiality, encrypt the file with a tool you trust before
> sending it, or replace `Cipher` in [`secure.py`](../clipstream/secure.py) by AES-256-GCM of the
> `cryptography` package.

As the salt is fixed, equal passwords give equal keys. Use a long random one.

## What arrives

The clipboard is untrusted input, so `recv` checks frames before using them and limits their size,
also after decompression. Tar entries go through Python's `data` filter, which rejects those that
would write outside the destination. But without a password, whoever can write to the clipboard can
be the sender: look at what you received before you run it.

## A pasted clipstream

`clipstream bootstrap` puts a program on the clipboard, and you run what you paste. The checksum in it
only detects damage: whoever can change the clipboard can change both. If you don't trust everything
that can write to it, compare the script by other means with what `clipstream bootstrap --print`
writes on the machine it came from (the line ends may differ), or get clipstream another way.

## Policy

Getting files past a locked-down RDP or Citrix clipboard may violate that system's policy. Make sure
you're allowed to.
