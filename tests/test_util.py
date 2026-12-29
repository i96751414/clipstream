"""The small helpers that any module may use."""
from _util import main

from clipstream.util import printable


def test_printable_text():
    for text, shown in (("", ""), ("a b\u00e9\u20ac", "a b\u00e9\u20ac"),
                        ("\x1b[31m\r\n\t\0", "?[31m????"), ("\u202eabc\ud800", "?abc?")):
        assert printable(text) == shown
    assert printable("no\nsuch\tkey", " ") == "no such key"


def test_printable_bytes():
    assert printable("\u20ac\n".encode()) == "\u20ac?"
    assert printable(b"\xff\xe2\x82") == "\ufffd\ufffd"  # not UTF-8, and cut in the middle


if __name__ == "__main__":
    main(globals())
