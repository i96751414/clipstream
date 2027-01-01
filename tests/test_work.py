"""The thread in which the command line works with a connection, in this process."""
import os
import sys
import tempfile
import threading
import time
from unittest import mock

from _util import main, raises

from clipstream import cli


def test_unexpected_errors_are_shown():
    shown = []
    work = cli._Work()
    with (mock.patch.object(cli, "_when_stopped"),
          mock.patch.object(threading, "excepthook", lambda args: shown.append(args.exc_type))):
        e = raises(RuntimeError, work.run, lambda: {}["nothing"])
        work.wait(5)
    assert shown == [KeyError] and "unexpected" in str(e)


def test_there_is_time_to_show_unexpected_errors():
    shown = []

    def show_slowly(args):
        time.sleep(0.3)
        shown.append(args.exc_type)

    with (tempfile.TemporaryDirectory() as folder,
          mock.patch.multiple(cli, _when_stopped=mock.DEFAULT, _ignore_signals=mock.DEFAULT,
                              _show_messages=mock.DEFAULT, _serve=mock.DEFAULT) as mocked,
          mock.patch.object(threading, "excepthook", show_slowly)):
        mocked["_serve"].side_effect = KeyError
        assert cli.main(["recv", "--dest", folder, "--via", f"file:{folder}/slot"]) == 1
        assert shown == [KeyError]


def test_work_gets_some_time_to_clean_up():
    work, cleaned, go_on = cli._Work(), [], threading.Event()

    def clean_up_slowly():
        work.check()
        stop[0]()
        try:
            work.check()
        except RuntimeError as e:
            time.sleep(0.2)
            cleaned.append(str(e))
            go_on.wait()

    stop = []
    with mock.patch.object(cli, "_when_stopped", stop.append):
        raises(KeyboardInterrupt, work.run, clean_up_slowly)
    work.wait(0.5)
    assert cleaned == ["interrupted"] and work._thread.is_alive()
    go_on.set()
    work.wait(5)
    assert not work._thread.is_alive()


def test_error_of_stdin_is_none_if_ctrl_c_caused_it():
    work = mock.Mock()
    with open(os.devnull) as fh, mock.patch.object(sys, "stdin", fh):
        stdin = cli._Stdin(work)
    with mock.patch.object(stdin, "_file") as file:
        file.read.side_effect = OSError("terminal closed")
        raises(OSError, stdin.read, 10)
        work.check_signals.side_effect = RuntimeError("interrupted")
        raises(RuntimeError, stdin.read, 10)


def test_no_summary_if_we_are_to_stop():
    args = cli._parser().parse_args(["recv"])
    work = cli._Work()
    with (mock.patch.object(cli, "recv_path", return_value=5),
          mock.patch.object(cli.RateMeter, "done") as summary):
        cli._serve(args, mock.Mock(), [], cli.AllowList(), cli.SkipList(), work)
        assert summary.call_count == 1
        work._stop()
        raises(RuntimeError, cli._serve, args, mock.Mock(), [], cli.AllowList(), cli.SkipList(),
               work)
        assert summary.call_count == 1


def test_no_thread_for_the_work_is_an_error_like_others():
    work = cli._Work()
    with (mock.patch.object(cli, "_when_stopped"),
          mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("too many"))):
        raises(RuntimeError, work.run, lambda: None)
        work.wait(5)


if __name__ == "__main__":
    main(globals())
