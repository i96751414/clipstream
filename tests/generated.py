"""Tests with inputs that Hypothesis makes up: python tests/generated.py

What arrives may be anything, as may what is sent, so these say what has to hold for all of
it. Always with the same inputs, so that they don't fail by chance where they are a gate.
To look for more, give a number of inputs for each test, which are then new ones every time:

    .venv/bin/python tests/generated.py 10000

Not one of the test_*.py, as those need nothing but Python."""
import contextlib
import json
import os
import random
import struct
import sys
import tarfile
import tempfile
import zlib

import _util
from _util import main
from hypothesis import HealthCheck, assume, given, settings, strategies as st
from test_engine import _add, _connected, _cut, _hear, _protocol
from test_transfer import END, _Script

from clipstream import encoding, mux, segment, socks, transfer
from clipstream.forward import AllowList, Target
from clipstream.frame import (
    F_ACK, F_DATA, F_FIN, F_HOLD, F_PING, F_RST, F_SYN, Frame, pack_options, pack_segments,
    unpack_options, unpack_segments,
)
from clipstream.mux import BY_SENDER, HEADER, HELLO, Mux
from clipstream.protocol import Due, State
from clipstream.secure import Cipher
from clipstream.sizing import FrameSize

SEARCH = int(sys.argv[1]) if len(sys.argv) > 1 else 0
settings.register_profile("ours", deadline=None, max_examples=SEARCH or 200,
                          derandomize=not SEARCH, suppress_health_check=list(HealthCheck),
                          **({} if SEARCH else {"database": None}))
settings.load_profile("ours")

CIPHER, OTHER = Cipher(b"password"), Cipher(b"another")  # slow to make


def cut(data, places):
    """``data`` in pieces"""
    places = sorted({p % (len(data) + 1) for p in places} | {0, len(data)})
    return [data[a:b] for a, b in zip(places, places[1:], strict=False)]


def many(what):
    """Lists of all lengths: by themselves, most would have only a few."""
    return st.sampled_from([0, 5, 25, 100]).flatmap(
        lambda n: st.lists(what, min_size=n, max_size=2 * n + 5))


PLACES = st.lists(st.integers(0, 1 << 20), max_size=8)


# -- frames ----------------------------------------------------------------------
def _fields(f):
    return tuple(getattr(f, name) for name in Frame.__slots__)


BYTE, INT, LONG = st.integers(0, 255), st.integers(0, 2**32 - 1), st.integers(0, 2**64 - 1)
FRAMES = st.builds(Frame, flags=BYTE, src=BYTE, session=LONG, seq=INT, ack=INT, tx=INT, echo=INT,
                   payload=st.binary(max_size=300))
CIPHERS = st.sampled_from([None, CIPHER])


@given(FRAMES, CIPHERS)
def test_frame_arrives_as_it_was_sent(f, cipher):
    assert _fields(Frame.unpack(f.pack(cipher), cipher)) == _fields(f)


def damaged(data, at, by):
    """``data`` with other bytes in one place"""
    at %= len(data)
    return data[:at] + bytes(a ^ b for a, b in zip(data[at:], by, strict=False)) + (
        data[at + len(by):])


PLACE, OTHERS = st.integers(0, 1 << 20), st.binary(min_size=1, max_size=4).filter(any)


@given(FRAMES, PLACE, OTHERS)
def test_damaged_bytes_are_noticed(f, at, by):
    blob = encoding.unwrap(f.pack())
    assume(damaged(blob, at, by) != blob)
    assert Frame.unpack(encoding.wrap(damaged(blob, at, by))) is None
    sealed = CIPHER.encrypt(blob)
    assert CIPHER.decrypt(sealed) == blob
    assume(damaged(sealed, at, by) != sealed)
    assert CIPHER.decrypt(damaged(sealed, at, by)) is None


ENCODINGS = st.sampled_from(encoding.KNOWN)


@given(FRAMES, CIPHERS, ENCODINGS, PLACE, st.integers(0, 3), st.binary(max_size=3))
def test_damaged_frame_is_never_taken_for_another(f, cipher, form, at, lost, new):
    held = f.pack(cipher, form)
    at %= len(held) + 1
    got = Frame.unpack(held[:at] + new + held[at + lost:], cipher)
    assert got is None or _fields(got) == _fields(f)


@given(FRAMES)
def test_frame_needs_the_password(f):
    assert Frame.unpack(f.pack(CIPHER), OTHER) is None
    assert Frame.unpack(f.pack(CIPHER)) is None
    assert Frame.unpack(f.pack(), CIPHER) is None


@given(st.binary(max_size=300), ENCODINGS, PLACE)
def test_packet_arrives_in_any_form_whatever_a_tool_adds(packet, form, n):
    held = encoding.wrap(packet, form)
    for added in (b"", b"\n", b"\r\n"):
        assert encoding.unwrap(held + added) == packet
    assert encoding.unwrap(held[:n % len(held)]) is None


@given(st.binary() | st.text().map(str.encode), CIPHERS)
def test_anything_may_be_in_the_slot(junk, cipher):
    for tag in (b"", encoding.TAG, *(e.tag for e in encoding.KNOWN), encoding.wrap(junk)[:10]):
        held = tag + junk
        assert Frame.unpack(held, cipher) is None
        assert encoding.version_of(held) is not None or not tag


@given(st.dictionaries(BYTE, st.binary(max_size=50)), PLACE, st.binary(max_size=50))
def test_options(options, end, junk):
    packed = pack_options(options)
    assert unpack_options(packed) == options
    assert unpack_options(packed[:end % (len(packed) + 1)]).items() <= options.items()
    unpack_options(junk)


# -- segments --------------------------------------------------------------------
class _Bytes:
    """A `Source`"""

    def __init__(self, data):
        self.data = data

    @property
    def waiting(self):
        return len(self.data)

    def take(self, n):
        out, self.data = self.data[:n], self.data[n:]
        return out


@given(st.lists(st.tuples(st.sampled_from([1, 2, 16, 100, 256]), st.integers(1, 20_000)),
                max_size=4), st.integers(segment.MIN_MTU, 5000), st.booleans(), PLACE)
def test_segments_hold_all_of_the_data_and_fit(parts, mtu, compress, seed):
    rng = random.Random(seed)  # the fewer values, the smaller it gets
    data = b"".join(bytes(rng.choices(range(values), k=n)) for values, n in parts)
    source, packer, got = _Bytes(data), segment.SegmentPacker(mtu, compress), b""
    while source.waiting:
        used, payload, packed = packer.pack(source)
        assert 0 < used and len(payload) <= mtu
        raw, = segment.unpack(pack_segments([(packed, payload)]))
        assert len(raw) == used
        got += raw
    assert got == data


@given(st.binary(max_size=200), st.integers(0, 1 << 20), st.binary(max_size=5))
def test_damaged_segment_is_noticed_or_the_same(data, at, new):
    packed = zlib.compress(data)
    at %= len(packed)
    damaged = packed[:at] + new + packed[at + len(new):]
    assert segment.unpack(pack_segments([(True, damaged)])) in (None, [data])
    segment.unpack(pack_segments([(True, new)]))


@given(st.lists(st.tuples(st.booleans(), st.binary(max_size=20)), min_size=1, max_size=5))
def test_segments_share_a_frame(segments):
    payload = pack_segments(segments)
    assert unpack_segments(payload) == segments
    for n in range(len(payload)):                     # what is cut off is never just missing
        assert unpack_segments(payload[:n]) != segments


@given(st.binary(max_size=60), st.integers(0, 5))
def test_any_payload_is_segments_or_refused(junk, skip):
    segments = unpack_segments(junk)
    assert segments is None or pack_segments(segments) == junk != b""
    segment.unpack(junk, skip)


# -- the protocol ----------------------------------------------------------------
class _Link:
    """Two connected ends and one clipboard, which others may write to."""

    def __init__(self, size):
        self.now = 10.0
        opts = [dict(size=FrameSize(size, 400, 100)) for _ in "ab"]
        self.ends = dict(zip("ab", _connected(a_opts=opts[0], b_opts=opts[1]), strict=True))
        self.sent, self.got = {"a": b"", "b": b""}, {"a": b"", "b": b""}
        self.slot, self.old = None, []

    def write(self, me):
        p = self.ends[me]
        _cut(p, self.now)
        due = p.frame_due(self.now, self.slot is None)
        if due != Due.NOTHING:
            self.slot = p.build_frame(due, self.now)
            self.old.append(self.slot)
            p.frame_written(self.slot, True, self.now)
        _cut(p, self.now, ahead=True)

    def read(self, me):
        p, f = self.ends[me], self.slot
        if f is not None and f.src != p.role:
            _hear(p, f, self.now)

    def take(self, me):
        self.got[me] += self.ends[me].recv.take(None)
        self.ends[me].data_read()

    def send(self, me, times=9):
        p, data = self.ends[me], b"%s%d;" % (me.encode(), len(self.sent[me])) * times
        if not p.send.closing and p.send.source.waiting + len(data) <= p.send.source.capacity:
            self.sent[me] += data
            _add(p, data, self.now)

    def send_more(self, me):
        self.send(me, 250)  # does not fit in one segment

    def end(self, me):
        self.ends[me].send.closing = True

    def resize(self, me):
        """As if a size had turned out to be good, or bad."""
        size = self.ends[me].send.size
        size.now = 100 if size.now > 100 else 300

    def check(self):
        for me, peer in ("ab", "ba"):
            p, other = self.ends[me], self.ends[peer]
            assert p.error is None, p.error
            got = self.got[me] + p.recv.unread
            assert self.sent[peer].startswith(got)
            if p.recv.eof:
                assert other.send.closing and got == self.sent[peer]
            if other.send.fin_acked:
                assert p.recv.eof


DOES = st.tuples(st.sampled_from([_Link.write, _Link.write, _Link.read, _Link.read, _Link.take,
                                  _Link.send, _Link.send_more, _Link.resize, _Link.end]),
                 st.sampled_from("ab"))
HAPPENS = st.one_of(DOES, DOES, DOES, st.none(), st.integers(0, 99),
                    st.sampled_from([0.1, 0.5, 3.0]))


@given(many(HAPPENS), st.sampled_from([100, 200, 400]))
def test_what_is_received_is_what_was_sent_whatever_happens(events, size):
    """Nothing is ever wrong or missing, though frames get lost and old ones come back. Once
    that is over, all of it arrives."""
    link = _Link(size)
    for event in events:
        link.now += 0.01
        if event is None:
            link.slot = None
        elif isinstance(event, float):
            link.now += event
        elif isinstance(event, int):
            link.slot = link.old[event % len(link.old)] if link.old else None
        else:
            does, me = event
            does(link, me)
        link.check()
    link.end("a")
    link.end("b")
    for _ in range(300):
        link.now += 0.2
        for me, peer in ("ab", "ba"):
            link.write(me)
            link.read(peer)
            link.take(peer)
        link.check()
    assert all(p.recv.eof and p.send.fin_acked for p in link.ends.values())


def flags(*usual):
    return st.sampled_from([True] * 15 + [False]).flatmap(
        lambda y: st.sampled_from(usual) if y else BYTE)


PAYLOAD = st.one_of(st.binary(max_size=20), st.lists(
    st.tuples(st.just(False), st.binary(max_size=20)), min_size=1, max_size=3).map(pack_segments))


@given(st.booleans(), many(st.tuples(
    flags(F_ACK | F_DATA, F_ACK, F_ACK | F_DATA | F_PING, F_ACK | F_HOLD, F_SYN),
    st.sampled_from([True, True, True, False]), st.integers(-1, 1), st.integers(0, 3),
    st.integers(-1, 3), st.integers(0, 9), PAYLOAD,
    st.sampled_from([0.01, 0.01, 1.0, 20.0]))))
def test_no_frame_breaks_the_protocol(listens, frames):
    """From a peer that knows the password, or without one. Only a FIN ends the stream."""
    p = _protocol(False, 1.0) if listens else _connected()[1]
    now, tx, fin = 10.0, 10, False
    session = p.session or 7 << 32
    for flags, ours, seq, ack, newer, echo, payload, wait in frames:
        now, tx = now + wait, tx + newer
        f = Frame(flags, 0, (p.session or session) if ours else 9 << 32,
                  max(0, p.recv.next_seq + seq), ack, payload, tx, echo)
        before, wanted = p.recv.next_seq, p.wants_data(f)
        data = segment.unpack(payload, before - f.seq) if wanted else None
        if wanted and data is None:
            continue  # `Connection` fails
        welcome = bool(data) and not (any(data) and p.recv.refuses_data)
        p.on_frame(f, data, now)
        assert p.recv.next_seq == before or welcome and p.recv.next_seq == before + len(data)
        fin = fin or p.recv.next_seq > before and bool(flags & F_FIN)
        assert p.recv.eof == fin
        assert p.state != State.CLOSED or fin or flags & F_RST
        if p.error is not None:
            assert p.error.isprintable()
        p.check_alive(now)
        due = p.frame_due(now, False)
        if due != Due.NOTHING:
            reply = p.build_frame(due, now)
            assert Frame.unpack(reply.pack()) is not None
            p.frame_written(reply, True, now)


# -- files -----------------------------------------------------------------------
class _Recorder:
    """A connection that keeps what `send_path` sends, to a receiver that leaves nothing out."""

    bytes_acked = 0

    def __init__(self):
        self.data = bytearray()
        self.answer = [b'{"skipped": []}', b""]

    def send(self, data):
        self.data += data

    def send_eof(self):
        pass

    def wait_sent(self, timeout):
        return True

    def recv(self):
        return self.answer.pop(0)

    def abort(self, reason):
        pass


def _listing(top):
    """-> {path: what is there}, below ``top``"""
    found = {}
    for folder, folders, files in os.walk(top):
        for name in folders + files:
            path = os.path.join(folder, name)
            if os.path.islink(path):
                what = "link", os.readlink(path)
            elif os.path.isdir(path):
                what = "folder", None
            else:
                with open(path, "rb") as fh:
                    what = "file", fh.read()
            found[os.path.relpath(path, top)] = what
    return found


NAMES = st.text(st.characters(exclude_characters="/\0", exclude_categories=["Cs"]),
                min_size=1, max_size=60).filter(
    lambda name: name not in (".", "..") and len(name.encode()) <= 200)
TREES = st.recursive(st.binary(max_size=2000), lambda inner: st.dictionaries(
    NAMES, inner, max_size=4), max_leaves=10)


def _make(path, tree):
    if isinstance(tree, bytes):
        with open(path, "wb") as fh:
            fh.write(tree)
    else:
        os.mkdir(path)
        for name, inner in tree.items():
            _make(os.path.join(path, name), inner)


@given(NAMES, TREES, PLACES)
def test_files_and_folders_arrive_as_they_were(name, tree, places):
    with tempfile.TemporaryDirectory() as tmp:
        src, dst = os.path.join(tmp, "src"), os.path.join(tmp, "dst")
        os.mkdir(src)
        _make(os.path.join(src, name), tree)
        sender = _Recorder()
        transfer.send_path(sender, os.path.join(src, name))
        transfer.recv_path(_Script(cut(bytes(sender.data), places)), dst)
        assert _listing(src) == _listing(dst)


# Up to 4 levels up, from a folder that is 6 deep: if one gets out, only to ours.
PARTS = st.lists(st.sampled_from(["a", "a", "b", "b", "..", ".", "", "c" * 120]),
                 min_size=1, max_size=4).map("/".join)
PATHS = st.one_of(PARTS, PARTS, PARTS.map("TOP/".__add__), PARTS.map("DEST/".__add__))
KINDS = st.sampled_from([tarfile.REGTYPE] * 4 + [tarfile.DIRTYPE] * 3 + [tarfile.SYMTYPE] * 3 + [
    tarfile.LNKTYPE, tarfile.LNKTYPE, tarfile.FIFOTYPE, tarfile.CHRTYPE, tarfile.CONTTYPE, b"?"])
# What a header may say that `tarfile` would not write: bytes, and where they go
FORGED = st.tuples(st.booleans(), st.integers(100, 511), st.one_of(
    st.binary(min_size=1, max_size=12), st.sampled_from([b"\x80" + bytes(10) + b"\1",
                                                         b"\xff" * 12, b"77777777777\0"])))
EXTRA = st.dictionaries(st.sampled_from(["path", "linkpath", "size", "mtime", "uid", "x",
                                         "GNU.sparse.major", "GNU.sparse.map",
                                         "GNU.sparse.name", "GNU.sparse.size"]),
                        st.one_of(PATHS, st.integers(-9, 9999).map(str), st.text(max_size=5),
                                  st.sampled_from(["1e999", "nan", "9" * 30, "a\0b"])),
                        max_size=2)
ENTRIES = st.lists(st.tuples(
    PATHS, KINDS, PATHS, st.sampled_from([0o644, 0o755, 0, 0o7777]), st.binary(max_size=30),
    st.sampled_from([False] * 5 + [True]).flatmap(lambda y: EXTRA if y else st.just({})),
    st.sampled_from([False] * 7 + [True]).flatmap(lambda y: FORGED if y else st.none()),
), min_size=1, max_size=12)


def _entry(name, kind, target, mode, data, extra, forged):
    info = tarfile.TarInfo(name)
    info.linkname, info.type, info.mode, info.pax_headers = target, kind, mode, extra
    has_data = kind in (tarfile.REGTYPE, tarfile.CONTTYPE, b"?")
    info.size = len(data) if has_data else 0
    header = info.tobuf(tarfile.PAX_FORMAT)
    if forged:
        fix, at, new = forged
        last = bytearray(header[-512:])
        last[at:at + len(new)] = new[:512 - at]
        if fix:
            last[148:156] = b" " * 8
            last[148:156] = b"%06o\0 " % sum(last)
        header = header[:-512] + last
    return header, data + bytes(-len(data) % 512) if has_data else b""


def _valid(entry):
    last = entry[0][-512:]
    with contextlib.suppress(ValueError):
        return int(last[148:156].strip(b"\0 "), 8) == sum(last[:148] + b" " * 8 + last[156:])
    return False


LOST = b"X" + tarfile.TarInfo("lost").tobuf()[1:]  # has the wrong checksum


@given(ENTRIES, PLACES, st.booleans(),
       st.sampled_from([END] * 5 + [b"", END + b"x", LOST + END]))
def test_no_archive_writes_outside_the_destination(entries, places, lenient, end):
    """... or raises what `cli` doesn't expect. Only one with a proper end succeeds."""
    with tempfile.TemporaryDirectory() as tmp:
        top = os.path.join(tmp, "1")
        dest = os.path.join(top, "2", "3", "4", "5", "dest")
        os.makedirs(dest)
        with open(os.path.join(top, "a"), "wb") as fh:
            fh.write(b"mine")

        def real(value):
            return value.replace("TOP", top).replace("DEST", dest)

        def outside():
            return {path: what for path, what in _listing(top).items()
                    if not path.startswith(os.path.relpath(dest, top) + os.sep)}
        made = [_entry(real(name), kind, real(target), mode, data,
                       {key: real(value) for key, value in extra.items()}, forged)
                for name, kind, target, mode, data, extra, forged in entries]
        archive = b"".join(header + content for header, content in made) + end
        before = outside()
        conn, skipped = _Script(cut(archive, places)), []
        try:
            transfer.recv_path(conn, dest, on_skip=skipped.append if lenient else None)
        except (RuntimeError, OSError, tarfile.TarError):  # as in `cli`
            assert conn.told is not None
        else:
            assert end == END and conn.told is None
            assert all(_valid(entry) for entry in made)
            assert bool(json.loads(conn.sent)["skipped"]) == bool(skipped)
        for folder, folders, _ in os.walk(dest):
            for path in (os.path.join(folder, name) for name in folders):
                if not os.path.islink(path):
                    os.chmod(path, 0o700)  # or we can't look at it, or remove it
        assert outside() == before


JSON = st.recursive(st.none() | st.booleans() | st.integers() | st.text(max_size=5),
                    lambda inner: st.lists(inner, max_size=4) | st.dictionaries(
                        st.sampled_from(["skipped", "x"]), inner, max_size=2), max_leaves=8)


ANSWERS = st.fixed_dictionaries({"skipped": st.lists(st.text(max_size=5), max_size=3)})


@given(st.binary(max_size=50) | (JSON | ANSWERS).map(lambda value: json.dumps(value).encode()))
def test_any_answer_of_the_receiver_is_safe_to_show(answer):
    class Conn:
        def __init__(self):
            self.chunks = [answer, b""] if answer else [b""]

        def recv(self):
            return self.chunks.pop(0)

    with contextlib.suppress(RuntimeError):
        assert all(why.isprintable() for why in transfer._read_result(Conn()))


# -- connections -----------------------------------------------------------------
class _Program:
    """The socket of a program that says ``chunks`` and hangs up."""

    def __init__(self, chunks):
        self.chunks, self.told = [c for c in chunks if c], b""

    def recv(self, n):
        if not self.chunks:
            return b""
        out, rest = self.chunks[0][:n], self.chunks[0][n:]
        self.chunks[:1] = [rest] if rest else []
        return out

    def sendall(self, data):
        self.told += data


@given(st.binary(max_size=30), PLACES, st.sampled_from([b"", b"\5\1\0", b"\5\1\0\5\1\0"]))
def test_any_socks_request_is_answered_or_refused(junk, places, start):
    program = _Program(cut(start + junk, places))
    try:
        host, port = socks.read_request(program)
    except socks.SocksError:
        pass
    else:
        assert 0 <= port <= 65535 and program.told == b"\5\0" and isinstance(host, str)


@given(st.binary(max_size=255), st.integers(0, 65535), st.binary(max_size=20), PLACES)
def test_socks_request_is_read_exactly(name, port, data, places):
    """What follows is data already."""
    program = _Program(cut(b"\5\1\0\5\1\0\3" + bytes([len(name)]) + name
                           + struct.pack(">H", port) + data, places))
    assert socks.read_request(program) == (name.decode("utf-8", "surrogateescape"), port)
    assert b"".join(program.chunks) == data


HOSTS = (st.text(st.sampled_from("abA1.-:*[]% \u0308\u212b\uff0e\uff1a\n"), max_size=8)
         | st.ip_addresses().map(lambda ip: f"[{ip}]" if ip.version == 6 else str(ip))
         | st.text(max_size=8))
TARGETS = st.tuples(HOSTS, st.integers(0, 70000).map(str) | st.text(max_size=3)).map(":".join)
ALIKE = st.tuples(st.sampled_from(["a", "A", "b.a", "x.B.a", "bb.a", "3.4", "1.2.3.4",
                                   "[::ffff:1.2.3.4]"]), st.sampled_from("112")).map(":".join)


@given(TARGETS)
def test_target_is_safe_to_show_and_means_the_same_again(text):
    try:
        target = Target.parse(text)
    except ValueError:
        return
    assert str(target).isprintable() and 1 <= target.port <= 65535
    assert Target.parse(str(target)) == target
    assert AllowList([str(target)]).permits(target)
    assert not AllowList([str(target)]).permits(target._replace(port=target.port % 65535 + 1))


@given(ALIKE | TARGETS, ALIKE | TARGETS)
def test_only_what_is_allowed_is_permitted(allowed, wanted):
    try:
        one, other = Target.parse(allowed), Target.parse(wanted)
    except ValueError:
        assume(False)
    same = (one.host.lower(), one.port) == (other.host.lower(), other.port)
    assert AllowList([allowed]).permits(other) == same
    if ":" not in one.host:
        below = AllowList([f"*.{one}"]).permits(other)
        assert below == (one.port == other.port and ":" not in other.host
                         and other.host.lower().endswith("." + one.host.lower()))


class _Wire:
    """The connection of a `Mux`, whose peer sends ``chunks`` and ends its stream."""

    def __init__(self, chunks):
        self.data, self.told = _Script(chunks), None

    def recv(self, n, timeout=None):
        # As it is: less than ``n`` if a chunk ends there
        if not self.data.data:
            self.data.data = memoryview(next(self.data.chunks, b""))
        out, self.data.data = self.data.data[:n], self.data.data[n:]
        return bytes(out)

    def send_from(self, source):
        pass

    def data_waiting(self):
        pass

    def send_eof(self):
        pass

    def abort(self, reason):
        self.told = reason

    def wait_sent(self, timeout):
        pass


USUAL = st.sampled_from([mux.OPEN, mux.OPEN, mux.DATA, mux.DATA, mux.DATA, mux.END, mux.RESET,
                         mux.WINDOW_UPDATE])
NUMBERS = st.integers(0, 99)
# What the peer must not send: type, its own stream?, number after its newest, payload
WRONG = st.sampled_from([
    [], [], [(mux.OPEN, True, 0, b"")], [(mux.OPEN, True, 2, b"")], [(mux.OPEN, False, 1, b"")],
    [(mux.DATA, True, 1, b"x")], [(mux.END, False, 1, b"")], [(0, True, 1, b"")],
    [(mux.OPEN, True, 1, b""), (0, True, 1, b"")], [(mux.OPEN, True, 1, b""), (99, True, 1, b"")],
    [(mux.OPEN, True, 1, b""), (mux.OPENED, True, 1, b"")],
    [(mux.OPEN, True, 1, b""), (mux.END, True, 1, b""), (mux.DATA, True, 1, b"x")],
    [(mux.OPEN, True, 1, b""), (mux.WINDOW_UPDATE, True, 1, b"xyz")]])


@given(many(st.tuples(USUAL, NUMBERS, st.binary(max_size=6))), WRONG, PLACES,
       st.sampled_from([b"", b"", b"x"]))
def test_streams_do_not_depend_on_how_their_data_is_cut(chunks, wrong, places, junk):
    """... and what the peer must not send is always noticed."""
    data, opened, ended = HELLO, 0, set()
    for kind, number, payload in chunks:
        number = number % opened + 1 if opened else 1
        if kind == mux.OPEN or not opened:
            kind, opened = mux.OPEN, opened + 1
            number = opened
        elif kind == mux.DATA and number in ended:
            continue
        elif kind == mux.WINDOW_UPDATE:
            payload = payload[:4].rjust(4, b"\0")
        elif kind == mux.RESET:
            payload = payload or b"\0"
        elif kind == mux.END:
            ended.add(number)
        data += HEADER.pack(kind | BY_SENDER, number, len(payload)) + payload
    for kind, theirs, more, payload in wrong:
        data += HEADER.pack(kind | (BY_SENDER if theirs else 0), opened + more,
                            len(payload)) + payload
    data += junk
    results = []
    for pieces in ([data], cut(data, places)):
        wire = _Wire([p for p in pieces if p])
        m = Mux(wire)
        m._reader.join(10)
        assert not m._reader.is_alive()
        error = str(m._error) if m._error else None
        assert error == wire.told and (error is None or error.startswith("invalid data"))
        assert bool(error) == bool(wrong or junk)
        streams = []
        while m._incoming:
            s = m._incoming.popleft()
            streams.append((s.target, bytes(s._unread), s._ended, str(s._error)))
        results.append((error, streams))
    assert results[0] == results[1]


@given(many(st.tuples(st.integers(1, 2 * mux.MIN_WINDOW), st.integers(1, 2 * mux.MIN_WINDOW),
                      st.booleans())))
def test_peer_whose_data_is_read_can_always_go_on(steps):
    """Though an update of its window may wait for data to go along with."""
    m = Mux(_Wire([]))
    m._reader.join(10)
    m._over = False                      # as if it had not ended
    with m._lock:
        m._on_chunk(mux.OPEN | BY_SENDER, 1, b"")
    s, allowed = m._incoming.popleft(), mux.MIN_WINDOW
    s._error = None
    m.take(100)
    for sent, read, more in steps:
        size = min(sent, allowed)
        allowed -= size
        with m._lock:
            for start in range(0, size, mux.MAX_CHUNK):
                m._on_chunk(mux.DATA | BY_SENDER, 1, bytes(min(size - start, mux.MAX_CHUNK)))
        if s._unread:
            s.recv(read)
        if more:
            s.send(b"data")
        said, kinds = m.take(10_000), []
        while said:
            kind, _, size = HEADER.unpack_from(said)
            payload, said = said[HEADER.size:][:size], said[HEADER.size + size:]
            kinds.append(kind)
            if kind == mux.WINDOW_UPDATE:
                allowed += int.from_bytes(payload, "big")
        assert kinds.count(mux.DATA) == more and kinds.count(mux.WINDOW_UPDATE) <= 1
        assert len(kinds) <= 2
        assert not m.waiting and allowed == s._window
        assert allowed + len(s._unread) >= s._limit // 2


if __name__ == "__main__":
    if SEARCH:
        _util.TOO_LONG = 24 * 3600
    main(globals())
