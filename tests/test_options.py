"""What the options mean, without connecting to anything."""
import argparse
import contextlib
import io
import os
import re
from unittest import mock

from _util import main, raises

from clipstream import __version__, cli
from clipstream.clipboard import Backend
from clipstream.transport import TransportError


def parse(*args):
    return cli._parser().parse_args(args)


def refuses(*args):
    """-> what it says about them"""
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        assert raises(SystemExit, parse, *args).code == 2
    return err.getvalue()


def connection(*args):
    """-> what the connection is made with"""
    with mock.patch.object(cli, "Connection", lambda transport, **options: options):
        return cli._make_conn(parse(*args), Backend(), active=True)


def password(*args, env=None):
    """-> (the password, whether we think there is one)"""
    with (mock.patch.dict(os.environ), mock.patch("getpass.getpass", lambda _: "asked ü")):
        os.environ.pop("CLIPSTREAM_PASSWORD", None)
        if env is not None:
            os.environ["CLIPSTREAM_PASSWORD"] = env
        args = parse(*args)
        return cli._password(args), cli._has_password(args)


def test_password_is_used_wherever_it_comes_from():
    """Or what is meant to be secret would be readable, without anyone noticing."""
    for cmd in ("recv", "pipe"):
        assert password(cmd) == (None, False)
        assert password(cmd, env="") == (None, False)
        assert password(cmd, env="env ü") == ("env ü".encode(), True)
        assert password(cmd, "--ask-password") == ("asked ü".encode(), True)
        assert password(cmd, "--password", "given ü") == ("given ü".encode(), True)
        # The more explicit one counts
        assert password(cmd, "--ask-password", env="env") == ("asked ü".encode(), True)
        assert password(cmd, "--ask-password", "--password", "given", env="env") == \
            (b"given", True)
    with mock.patch.dict(os.environ, CLIPSTREAM_PASSWORD="env"):
        assert connection("recv")["password"] == b"env"


def test_password_that_is_not_utf_8():
    """What Python makes of one, as an argument or in the environment. Any bytes will do."""
    raw = b"caf\xe9"
    given = raw.decode("utf-8", "surrogateescape")
    assert password("recv", "--password", given) == (raw, True)
    assert password("recv", env=given) == (raw, True)


def test_version():
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        assert raises(SystemExit, parse, "--version").code == 0
    assert out.getvalue() == f"clipstream {__version__}\n"


def test_defaults_are_those_in_the_docs():
    made = connection("recv")
    assert (made["mtu"], made["max_mtu"], made["idle_timeout"], made["rewrite_pause"],
            made["compress"]) == (None, None, 60, 0.1, True)


def test_options_reach_the_connection():
    made = connection("recv", "--mtu", "100", "--idle-timeout", "7", "--no-compress")
    assert (made["mtu"], made["idle_timeout"], made["compress"]) == (100 * 1024, 7, False)


def test_size_of_a_frame():
    """Where it starts, how large it may get, or both"""
    def sizes(*args):
        made = connection("recv", *args)
        return made["mtu"], made["max_mtu"]

    assert sizes("--max-mtu", "128") == (None, 128 * 1024)
    assert sizes("--mtu", "512", "--max-mtu", "2048") == (512 * 1024, 2048 * 1024)
    assert cli._misfits(parse("recv", "--mtu", "512", "--max-mtu", "511")) == \
        "--max-mtu can't be less than --mtu"
    for fine in (("--mtu", "512", "--max-mtu", "512"), ("--max-mtu", "1"), ("--mtu", "512")):
        assert not cli._misfits(parse("recv", *fine))
    assert "must be 1..65536\n" in refuses("recv", "--max-mtu", "65537")


def test_limits_of_numbers():
    assert connection("recv", "--mtu", "1")["mtu"] == 1024
    assert connection("recv", "--mtu", "65536")["mtu"] == 65536 * 1024
    for wrong in ("0", "65537", "-1"):
        assert "must be 1..65536\n" in refuses("recv", "--mtu", wrong)
    for wrong in ("0", "-1", "inf", "nan"):
        assert "must be positive" in refuses("recv", "--idle-timeout", wrong)


def test_looking_less_often_is_an_option():
    assert connection("recv")["max_poll"] is None
    assert connection("forward", "--max-poll", "2")["max_poll"] == 2
    assert "must be at most 2\n" in refuses("recv", "--max-poll", "2.1")
    for wrong in ("0", "-1", "nan"):
        assert "must be positive" in refuses("recv", "--max-poll", wrong)


def test_wrong_arguments_are_explained():
    assert "'x' is not a port" in refuses("forward", "-D", "x")
    assert "nowhere" in refuses("forward", "-L", "80:nowhere")
    assert "invalid choice" in refuses("recv", "--role", "both")
    assert "required" in refuses()
    assert "invalid choice: 'install'" in refuses("install", "folder")


def test_what_to_use_instead_of_the_clipboard():
    def wrong(*args):
        return cli._misfits(parse("recv", *args))

    file, cmd = "file:/slot", "cmd:tool"
    assert not wrong()
    assert not wrong("--via", file)
    assert not wrong("--via-in", file, "--via-out", cmd)
    assert not wrong("--via-in", cmd, "--via-out", cmd, "--via-token", cmd)
    for both in (["--via-in", file], ["--via-out", file], ["--via-in", file, "--via-out", file]):
        assert "either" in wrong("--via", file, *both)
    assert "need each other" in wrong("--via-in", file) and wrong("--via-out", file)
    assert "different commands" in wrong("--via", cmd)
    for source, token in ((file, cmd), (cmd, file)):
        assert "has to be a command" in wrong("--via-in", source, "--via-out", cmd,
                                              "--via-token", token)
    assert "has to be a command" in wrong("--via-token", cmd)
    for option in ("--via", "--via-in", "--via-out", "--via-token"):
        assert "must start with file: or cmd:" in refuses("pipe", option, "/slot")
    assert not cli._misfits(parse("bootstrap"))
    with mock.patch.object(cli, "get_backend", lambda: "the clipboard"):
        assert cli._open_slot(parse("recv")) == "the clipboard"
    with mock.patch.object(cli, "ViaTransport", lambda *addresses: addresses):
        assert cli._open_slot(parse("recv", "--via", file)) == (file, None, None)
        assert cli._open_slot(parse("recv", "--via-in", cmd, "--via-out", file, "--via-token",
                                    "cmd:token")) == (cmd, file, "cmd:token")


def test_help_explains_every_command_and_option():
    def check(parser):
        for action in parser._actions:
            if isinstance(action, argparse._SubParsersAction):
                explained = {a.dest: a.help for a in action._choices_actions}
                for name, sub in action.choices.items():
                    assert explained.get(name), name
                    check(sub)
            else:
                assert action.help, (parser.prog, action.dest)

    parser = cli._parser(pasted=True)
    check(parser)
    assert parser.description and "install" in parser.format_help()


def messages(debug):
    err = io.StringIO()
    before = cli.log.handlers, cli.log.level
    try:
        with mock.patch("sys.stderr", err):
            cli._show_messages(debug)
            cli.log.info("hello")
            cli.log.debug("detail")
    finally:
        cli.log.handlers = before[0]
        cli.log.setLevel(before[1])
    return err.getvalue()


def test_debug_shows_more_and_when():
    assert messages(debug=False) == "[clipstream] hello\n"
    assert re.fullmatch(r"\[clipstream \d\d:\d\d:\d\d\.\d{3}\] hello\n"
                        r"\[clipstream \d\d:\d\d:\d\d\.\d{3}\] detail\n", messages(debug=True))


def test_content_that_does_not_stay():
    """The transfer is done, so that is only worth a warning."""
    slot = mock.Mock()
    slot.close.side_effect = TransportError("it is gone")
    with mock.patch.object(cli.log, "warning") as warning:
        cli._close(slot)
        cli._close(None)
    assert warning.call_args.args == ("warning: %s", slot.close.side_effect)


if __name__ == "__main__":
    main(globals())
