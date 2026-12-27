import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from clipstream.frame import (
    F_ACK, F_DATA, Frame, OPT_SERVICE, TAG, looks_like_frame, pack_options, unpack_options,
)
from clipstream.secure import Cipher


def test_roundtrip_plain():
    f = Frame(flags=F_DATA | F_ACK, src=1, session=4242, seq=7, ack=3,
              payload=b"hello world" * 100, tx=12, echo=34)
    text = f.pack()
    assert text.startswith(TAG)
    g = Frame.unpack(text)
    assert g is not None
    assert (g.flags, g.src, g.session, g.seq, g.ack, g.tx, g.echo, g.payload) == \
           (f.flags, f.src, f.session, f.seq, f.ack, f.tx, f.echo, f.payload)
    assert Frame.unpack(text + "\r\n") is not None  # appended by some tools


def test_options():
    options = {OPT_SERVICE: b"send", 200: b"", 7: bytes(1000)}
    assert unpack_options(pack_options(options)) == options
    assert unpack_options(b"") == {}                  # from a peer that knows of none
    for n in range(1, 8):                             # nothing that raises
        assert unpack_options(pack_options({OPT_SERVICE: b"send"})[:-n]) == {}


def test_foreign_text_rejected():
    assert Frame.unpack("just some clipboard text") is None
    assert Frame.unpack("") is None
    assert Frame.unpack(TAG + "!!!not-base64!!!") is None


def test_foreign_and_undecodable_told_apart():
    assert not looks_like_frame("just some clipboard text")
    assert not looks_like_frame(None)
    assert looks_like_frame("CS2:from-an-older-version")
    assert looks_like_frame(Frame().pack(Cipher(b"other password")))


def test_corruption_detected():
    text = Frame(flags=F_DATA, session=1, seq=1, payload=b"abcdef").pack()
    for i in range(len(text)):
        bad = text[:i] + ("A" if text[i] != "A" else "B") + text[i + 1:]
        assert Frame.unpack(bad) is None, i
        assert Frame.unpack(text[:i]) is None, i


def test_encrypted_roundtrip_and_auth():
    c1 = Cipher(b"correct horse")
    c2 = Cipher(b"correct horse")
    c3 = Cipher(b"wrong password")
    f = Frame(flags=F_DATA | F_ACK, src=0, session=99, seq=5, ack=2,
              payload=os.urandom(5000))
    text = f.pack(c1)
    assert Frame.unpack(text, c2).payload == f.payload   # right key decrypts
    assert Frame.unpack(text, c3) is None                # wrong key: auth fails
    assert Frame.unpack(text) is None                    # no key on ciphertext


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
