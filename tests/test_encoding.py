"""The forms in which a frame is stored."""
import base64

from _util import main, rand_bytes

from clipstream.encoding import (
    BASE64, FOR, KNOWN, RAW, TAG, VERSION, unwrap, version_of, wrap,
)
from clipstream.transport import Holds

# Those that some tools add or take for something else, at the end too
PACKETS = [b"", b"\n", b"\r\n", b"\0", b"x\r\n", b"=", bytes(range(256)), TAG, RAW.tag, BASE64.tag,
           *(rand_bytes(n, n) for n in range(1, 40))]


def test_layout():
    """What peers of this version have to agree on."""
    assert wrap(b"abc\n") == wrap(b"abc\n", RAW) == b"CS1:R:\0\0\0\4abc\n"
    assert wrap(b"abc\n", BASE64) == b"CS1:B:AAAABGFiYwo="


def test_each_encoding_gives_the_packet():
    for encoding in KNOWN:
        for packet in PACKETS:
            for added in (b"", b"\n", b"\r\n", b"\r\n\n", b" "):    # by a tool
                assert unwrap(wrap(packet, encoding) + added) == packet


def test_everything_that_a_slot_can_hold_has_an_encoding():
    assert set(FOR) == set(Holds) and set(FOR.values()) <= set(KNOWN)
    assert all(wrap(packet, FOR[Holds.ASCII]).isascii() for packet in PACKETS)
    assert FOR[Holds.BYTES] is RAW              # the smallest


def test_tags_are_told_apart():
    for a in KNOWN:
        assert version_of(a.tag) == VERSION and a.tag.startswith(TAG)
        assert not any(b.tag.startswith(a.tag) for b in KNOWN if b is not a)


def test_part_of_one():
    for encoding in KNOWN:
        held = wrap(b"abcdefg", encoding)
        for n in range(len(held)):
            assert unwrap(held[:n]) is None, n
        assert unwrap(b"x" + held) is None


def test_foreign_content():
    for held in (b"", b"copied\n", b"\xff\0", b"CS2:AAAA", b"CS1:", b"CS1:X:AAAAAA==",
                 b"CS1:R:", b"CS1:R:\0\0\0", b"CS1:B:", b"CS1:B:!AAA", b"CS1:B:AAA",
                 b"CS1:B:AAAA\nAA==", b"CS1:B:\xff", base64.b64encode(b"copied")):
        assert unwrap(held) is None, held


def test_what_looks_like_a_frame():
    for held, version in ((wrap(b"abc"), VERSION), (wrap(b"abc", BASE64), VERSION),
                          (b"CS1:B:!", 1), (b"CS2:AAAA", 2), (b"CS12:x", 12)):
        assert version_of(held) == version, held
    # Python refuses to convert a number that is too long.
    for held in (b"", b"copied", b"CS:", b"CS1", b" " + wrap(b"abc"), b"CS" + b"1" * 9999 + b":"):
        assert version_of(held) is None, held


if __name__ == "__main__":
    main(globals())
