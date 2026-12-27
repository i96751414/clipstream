"""The server side of a SOCKS5 request (RFC 1928), up to the point where data flows.

Only ``CONNECT`` without authentication, as `forward` needs it: names are passed on as the
program gave them, and nothing is connected here."""

from __future__ import annotations

import ipaddress
import socket

VERSION = 5
NO_AUTH = 0
CONNECT = 1
IPV4, NAME, IPV6 = 1, 3, 4

# replies
SUCCEEDED = 0
FAILED = 1
NOT_ALLOWED = 2
NETWORK_UNREACHABLE = 3
HOST_UNREACHABLE = 4
REFUSED = 5
BAD_COMMAND = 7
BAD_ADDRESS = 8


class SocksError(RuntimeError):
    """The program asked for something we don't do, or doesn't speak SOCKS5. It has been
    told, as far as possible."""


def read_request(sock: socket.socket) -> tuple[str, int]:
    """Do the handshake -> the host and port that the program wants to connect to, neither
    of them checked. Answer with `reply`."""
    version, count = _read(sock, 2)
    if version != VERSION:
        raise SocksError("not a SOCKS5 request")
    if NO_AUTH not in _read(sock, count):
        sock.sendall(bytes([VERSION, 0xFF]))
        raise SocksError("the program insists on a SOCKS password")
    sock.sendall(bytes([VERSION, NO_AUTH]))

    version, command, _, kind = _read(sock, 4)
    if version != VERSION:
        raise SocksError("not a SOCKS5 request")
    host = ""
    if kind == IPV4:
        host = str(ipaddress.IPv4Address(_read(sock, 4)))
    elif kind == IPV6:
        host = str(ipaddress.IPv6Address(_read(sock, 16)))
    elif kind == NAME:
        host = _read(sock, _read(sock, 1)[0]).decode("utf-8", "surrogateescape")
    else:
        reply(sock, BAD_ADDRESS)
        raise SocksError("unknown type of address")
    port = int.from_bytes(_read(sock, 2), "big")
    if command != CONNECT:
        reply(sock, BAD_COMMAND)
        raise SocksError("only the SOCKS command CONNECT is supported")
    return host, port


def reply(sock: socket.socket, code: int) -> None:
    # The address we are connected from is only known to the other side. Nobody needs it.
    sock.sendall(bytes([VERSION, code, 0, IPV4]) + bytes(6))


def _read(sock: socket.socket, n: int) -> bytes:
    """Exactly ``n`` bytes, and no more: what follows may be data."""
    data = b""
    while len(data) < n:
        more = sock.recv(n - len(data))
        if not more:
            raise SocksError("the program hung up during the SOCKS handshake")
        data += more
    return data
