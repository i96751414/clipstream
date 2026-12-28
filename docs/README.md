# clipstream documentation

**Using it**

- [Usage](usage.md): sending and receiving, all options, exit codes
- [Connecting programs](pipe.md): `pipe`, its rules for scripts, and SSH
- [Forwarding ports](forward.md): `forward`: many connections, a SOCKS proxy, and what to allow
- [Without a clipboard](via.md): `--via`: a shared file, or commands such as `redis-cli`
- [Troubleshooting](troubleshooting.md): size limits, clipboard managers, what the errors mean
- [Performance](performance.md): measurements, and choosing `--mtu`
- [Security](security.md): encryption, and what an untrusted peer can do

**Building on it**

- [Library](library.md): the `Connection` and `Mux` APIs, and your own transports
- [Protocol](protocol.md): how to build a reliable stream on a single slot
- [Development](development.md): tests, benchmarks, architecture

`assets/social-preview.png` is the picture for GitHub's *Settings > General > Social preview*.
