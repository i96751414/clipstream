import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from clipstream.encoding import RAW, VERSION, version_of, wrap
from clipstream.frame import (
    F_ACK, F_DATA, Frame, OPT_SERVICE, pack_options, unpack_options,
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


if __name__ == "__main__":
    from _util import main
    main(globals())
