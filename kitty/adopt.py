#!/usr/bin/env python
# kitty-tj (Troy's fork): adopting a pty from another terminal, so that a running program moves into a new tab here
# without being restarted. Probe code: kitty-private/probes/, spec section "Moving a session from stock kitty to
# kitty-tj".
#
# With KITTY_TJ_ADOPT_SOCKET=<path> in its environment, kitty-tj listens on that unix socket. A sender connects and
# sends one message: a JSON object (pid, cols, rows, title, cwd, cmdline, stopped_pids) with the pty master fd
# attached (SCM_RIGHTS). kitty-tj opens a new tab whose window uses that fd, sets the pty size to the window,
# sends SIGWINCH to the foreground process group so it redraws, and answers with a JSON line.
# When the tab is closed, the processes the sender stopped (stopped_pids) are continued, so the SIGHUP kitty sends
# on close, and the one stock kitty sent earlier, reach them.

import json
import os
import queue
import signal
import socket
from contextlib import suppress
from typing import Any

from .utils import log_error

pending: dict[str, Any] | None = None
incoming: 'queue.Queue[tuple[socket.socket, dict[str, Any], int]]' = queue.Queue()


def take_pending() -> dict[str, Any] | None:
    global pending
    ans, pending = pending, None
    return ans


listener: socket.socket | None = None


def _accept() -> None:
    # Python threads do not run while kitty's main loop holds the GIL (seen: a listener thread never accepted), so the
    # listening socket is non-blocking and polled from a timer on the main thread.
    assert listener is not None
    while True:
        try:
            conn, _ = listener.accept()
        except BlockingIOError:
            return
        try:
            conn.settimeout(2)
            msg, fds, _flags, _addr = socket.recv_fds(conn, 65536, 4)
            if not fds:
                conn.sendall(b'{"ok": false, "error": "no fd"}\n')
                conn.close()
                continue
            for extra in fds[1:]:
                os.close(extra)
            incoming.put((conn, json.loads(msg), fds[0]))
            log_error(f'kitty-tj adopt: received fd {fds[0]}')
        except Exception as e:
            log_error(f'kitty-tj adopt: bad message: {e}')
            with suppress(Exception):
                conn.close()


def _continue(pids: list[int], window: Any = None) -> None:
    for pid in pids:
        with suppress(OSError):
            os.kill(pid, signal.SIGCONT)


def _process(timer_id: int | None = None) -> None:
    from .boss import get_boss


    boss = get_boss()
    _accept()
    if not incoming.empty():
        log_error('kitty-tj adopt: processing')
    while True:
        try:
            conn, info, fd = incoming.get_nowait()
        except queue.Empty:
            return
        global pending
        reply: dict[str, Any] = {'ok': False}
        try:
            info['fd'] = fd
            pending = info
            tab = boss._new_tab(())
            pending = None
            w = tab.active_window if tab else None
            if w is None:
                os.close(fd)
                reply['error'] = 'no window created'
            else:
                if info.get('title'):
                    w.set_title(info['title'])
                w.actions_on_close.append(lambda window, p=list(info.get('stopped_pids') or ()): _continue(p))
                # the layout already set the size (resize_pty); make sure the program redraws even if the size did
                # not change
                fg = os.tcgetpgrp(fd)
                with suppress(OSError):
                    os.killpg(fg, signal.SIGWINCH)
                reply = {'ok': True, 'window_id': w.id, 'tab_id': tab.id if tab else 0, 'foreground_pgrp': fg,
                         'size': [w.screen.columns, w.screen.lines]}
        except Exception as e:
            pending = None
            import traceback
            traceback.print_exc()
            reply['error'] = repr(e)
        with suppress(Exception):
            conn.sendall(json.dumps(reply).encode() + b'\n')
            conn.close()



def start_if_requested() -> None:
    path = os.environ.get('KITTY_TJ_ADOPT_SOCKET')
    if not path:
        return
    from .fast_data_types import add_timer

    global listener
    with suppress(FileNotFoundError):
        os.unlink(path)
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(path)
    os.chmod(path, 0o600)
    listener.listen(4)
    listener.setblocking(False)
    add_timer(_process, 0.1, True)
    log_error(f'kitty-tj adopt: listening on {path}')
