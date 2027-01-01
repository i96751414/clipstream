import os
from unittest import mock

from _util import main, raises

from clipstream import frame, secure
from clipstream.encoding import RAW, VERSION, version_of, wrap
from clipstream.frame import (
    F_ACK, F_DATA, Frame, MAX_SEGMENTS, OPT_SERVICE, pack_options, pack_segments, unpack_options,
    unpack_segments,
)
from clipstream.secure import Cipher


def test_roundtrip_plain():
    f = Frame(flags=F_DATA | F_ACK, src=1, session=4242, seq=7, ack=3,
              payload=b"hello world" * 100, tx=12, echo=34)
    raw = f.pack()
    assert raw.startswith(RAW.tag)
    g = Frame.unpack(raw)
    assert g is not None
    assert (g.flags, g.src, g.session, g.seq, g.ack, g.tx, g.echo, g.payload) == \
           (f.flags, f.src, f.session, f.seq, f.ack, f.tx, f.echo, f.payload)
    assert Frame.unpack(raw + b"\r\n") is not None  # appended by some tools


def test_log_shows_all_flags():
    flags = [getattr(frame, name) for name in dir(frame) if name.startswith("F_")]
    assert str(Frame(flags=sum(flags))).count("|") == len(flags) - 1
    assert str(Frame(flags=F_ACK)).endswith("[ACK])")


def test_options():
    options = {OPT_SERVICE: b"send", 200: b"", 7: bytes(1000)}
    assert unpack_options(pack_options(options)) == options
    assert unpack_options(b"") == {}                  # from a peer that knows of none
    for n in range(1, 8):                             # nothing that raises
        assert unpack_options(pack_options({OPT_SERVICE: b"send"})[:-n]) == {}


def test_foreign_content_rejected():
    for foreign in (b"just some clipboard text", b"", RAW.tag, wrap(b""), wrap(b"x" * 100)):
        assert Frame.unpack(foreign) is None, foreign


def test_foreign_and_undecodable_told_apart():
    assert version_of(b"just some clipboard text") is None and version_of(b"") is None
    assert version_of(b"CS2:from-another-version") == 2
    assert version_of(Frame().pack(Cipher(b"other password"))) == VERSION


def test_segments_that_are_not_valid():
    good = pack_segments([(True, b"ab"), (False, b"")])
    assert unpack_segments(good) == [(True, b"ab"), (False, b"")]
    for n in range(1, len(good)):                     # cut off, but between two segments
        assert (unpack_segments(good[:n]) is None) == (n != len(good) // 2 + 1), n
    assert unpack_segments(b"\x02" + good[1:]) is None
    full = pack_segments([(False, b"")] * MAX_SEGMENTS)
    assert len(unpack_segments(full)) == MAX_SEGMENTS
    assert unpack_segments(full + pack_segments([(False, b"")])) is None


def test_corruption_detected():
    raw = Frame(flags=F_DATA, session=1, seq=1, payload=b"abcdef").pack()
    for i in range(len(raw)):
        for bit in range(8):
            assert Frame.unpack(raw[:i] + bytes([raw[i] ^ 1 << bit]) + raw[i + 1:]) is None, i
        assert Frame.unpack(raw[:i]) is None, i


def test_encrypted_roundtrip_and_auth():
    c1 = Cipher(b"correct horse")
    c2 = Cipher(b"correct horse")
    c3 = Cipher(b"wrong password")
    f = Frame(flags=F_DATA | F_ACK, src=0, session=99, seq=5, ack=2,
              payload=os.urandom(5000))
    raw = f.pack(c1)
    assert Frame.unpack(raw, c2).payload == f.payload   # right key decrypts
    assert Frame.unpack(raw, c3) is None                # wrong key: auth fails
    assert Frame.unpack(raw) is None                    # no key on ciphertext


def test_encrypted_data_cannot_be_changed():
    """The checksum inside is no protection: who changes one can also adjust the other."""
    cipher = Cipher(b"password")
    sealed = cipher.encrypt(b"pay 100")
    assert cipher.decrypt(sealed) == b"pay 100"
    for i in range(len(sealed)):
        assert cipher.decrypt(sealed[:i] + bytes([sealed[i] ^ 1]) + sealed[i + 1:]) is None, i


def test_each_end_has_a_key_of_its_own():
    """Else the same password gives the same keys each time, which can be prepared for."""
    a, b = Cipher(b"password"), Cipher(b"password")
    salts = {c.encrypt(b"x")[:16] for c in (a, a, b, b)}
    assert len(salts) == 2
    assert b.decrypt(a.encrypt(b"from a")) == b"from a" and a.decrypt(b.encrypt(b"")) == b""
    other = b.encrypt(b"x")[:16] + a.encrypt(b"x")[16:]
    assert a.decrypt(other) is None and b.decrypt(other) is None


def test_key_is_made_once_for_each_peer():
    """It takes long, so not for each frame, but not all that ever came are remembered either."""
    cipher, peer = Cipher(b"password"), Cipher(b"password")
    made = []
    derive = mock.Mock(side_effect=lambda salt: made.append(salt) or (b"", b""))
    with mock.patch.object(secure.Cipher, "_derive", derive):
        cipher = Cipher(b"password")
        for _ in range(3):
            cipher.decrypt(peer.encrypt(b"x"))
            cipher.encrypt(b"y")
        assert len(made) == 2
        for i in range(100):
            cipher.decrypt(bytes([i]) * 60)
        assert cipher._keys.cache_info().currsize < 10


def test_key_derivation():
    """What peers of this version have to agree on: it can't change without a new version."""
    with mock.patch("os.urandom", lambda n: bytes(range(n))):
        sealed = Cipher(b"password").encrypt(b"attack at dawn")
    assert sealed.hex() == (
        "000102030405060708090a0b0c0d0e0f000102030405060708090a0b0c0d0e0f90bb6614ba23bda1"
        "6ee1e30fd53632c921129b7ff3a01dafbf0711e19131")


def test_python_without_scrypt_is_explained():
    for error in (AttributeError("no scrypt"), ValueError("disabled for FIPS")):
        with mock.patch("hashlib.scrypt", side_effect=error):
            assert "can't use a password" in str(raises(RuntimeError, Cipher, b"password"))


if __name__ == "__main__":
    main(globals())
