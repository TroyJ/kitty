#!/usr/bin/env python
# kitty-tj (Troy's fork): moving a tab, with its running programs, from another kitty (stock kitty) into kitty-tj,
# without restarting them. Spec: kitty-private, docs/spec.md, "Moving a tab from stock kitty to kitty-tj".
#
# The adopt socket: kitty-tj always listens on /tmp/kitty-tj-adopt-<pid> (KITTY_TJ_ADOPT_SOCKET overrides the path).
# A sender (kitty/adopt_send.py, run inside the other kitty) connects and sends one message: a JSON object describing
# the tab (title, layout, layout state, one entry per window: pid, title, cwd, cmdline, stopped_pids) with one pty
# master fd per window attached (SCM_RIGHTS). kitty-tj opens one tab with a window per fd, restores the layout, sends
# SIGWINCH so each program redraws at the new size, and answers with a JSON line.
#
# The drop: a tab dragged out of another kitty carries application/net.kovidgoyal.kitty-tab-<its pid> = the tab id.
# Dropped on kitty-tj, Boss.on_drop calls pull_tab(), which runs adopt_send.py inside that kitty through its control
# socket unix:/tmp/kitty-<pid>.
#
# Ending: the sender stopped the session leader (login) and the shell of each window, so they hold the terminal open
# after the moved program ends. kitty-tj watches the program (the foreground process group leader at the time of the
# move) with kqueue NOTE_EXIT; when it exits, or when the window is closed here, the stopped processes get SIGHUP and
# SIGCONT, so they exit, and the window is closed.

import json
import os
import queue
import re
import select
import signal
import socket
import subprocess
from contextlib import suppress
from typing import Any

from .utils import log_error

TAB_MIME_RE = re.compile(r'^application/net\.kovidgoyal\.kitty-tab-(\d+)$')
CLOSE_GRACE = 1.5  # seconds between hanging up the stopped processes and closing the window from here

pending: dict[str, Any] | None = None
incoming: 'queue.Queue[tuple[socket.socket, dict[str, Any], list[int]]]' = queue.Queue()
listener: socket.socket | None = None
socket_path = ''
kq: Any = None
# pid of a watched program -> (window id, stopped pids)
watched: dict[int, tuple[int, list[int]]] = {}
# window id -> monotonic time by which it must be closed (its stopped processes were hung up)
closing: dict[int, float] = {}
# watched pids whose leader was already gone when the move happened: the process group is polled instead
group_watched: set[int] = set()
pulls: list[tuple[subprocess.Popen[bytes], int, int]] = []
# os window id -> the tab drag types registered on it (see _register_senders)
registered: dict[int, set[str]] = {}
last_scan = 0.
SCAN_INTERVAL = 1.0
SENDER_SOCKET_RE = re.compile(r'^kitty-(\d+)$')


def debug(msg: str) -> None:
    # KITTY_TJ_ADOPT_DEBUG=<file> appends the steps of each move there (a kitty started by Launch Services logs to the
    # system log, not to its stderr).
    if path := os.environ.get('KITTY_TJ_ADOPT_DEBUG'):
        import time
        with suppress(OSError), open(path, 'a') as f:
            f.write(f'{time.strftime("%H:%M:%S")} {msg}\n')


def take_pending() -> dict[str, Any] | None:
    global pending
    ans, pending = pending, None
    return ans


def _accept() -> None:
    # Python threads do not run while kitty's main loop holds the GIL (seen: a listener thread never accepted), so the
    # listening socket is non-blocking and polled from a timer on the main thread.
    if listener is None:
        return
    while True:
        try:
            conn, _ = listener.accept()
        except BlockingIOError:
            return
        except OSError as e:
            log_error(f'kitty-tj adopt: accept failed: {e}')
            return
        try:
            conn.setblocking(True)
            conn.settimeout(2)
            msg, fds, _flags, _addr = socket.recv_fds(conn, 1024 * 1024, 64)
            info = json.loads(msg)
            if not fds or len(fds) != len(info.get('windows') or ()):
                for fd in fds:
                    os.close(fd)
                conn.sendall(b'{"ok": false, "error": "the number of fds does not match the windows"}\n')
                conn.close()
                continue
            incoming.put((conn, info, list(fds)))
            debug(f'received {len(fds)} fds')
        except Exception as e:
            log_error(f'kitty-tj adopt: bad message: {e}')
            with suppress(Exception):
                conn.close()


def hang_up(pids: list[int]) -> None:
    # The processes are stopped: SIGHUP stays pending until SIGCONT delivers it. login and the shell end on it.
    for pid in pids:
        with suppress(OSError):
            os.kill(pid, signal.SIGHUP)
        with suppress(OSError):
            os.kill(pid, signal.SIGCONT)


def _program_ended(pid: int) -> None:
    from .boss import get_boss
    from .fast_data_types import monotonic

    entry = watched.pop(pid, None)
    if entry is None:
        return
    window_id, stopped = entry
    debug(f'program {pid} of window {window_id} ended; hanging up {stopped}')
    hang_up(stopped)
    if get_boss().window_id_map.get(window_id) is not None:
        closing[window_id] = monotonic() + CLOSE_GRACE


def _watch(pid: int, window_id: int, stopped: list[int]) -> None:
    global kq
    if kq is None:
        kq = select.kqueue()
    watched[pid] = (window_id, stopped)
    try:
        kq.control([select.kevent(pid, filter=select.KQ_FILTER_PROC, flags=select.KQ_EV_ADD | select.KQ_EV_ONESHOT,
                                  fflags=select.KQ_NOTE_EXIT)], 0, 0)
    except OSError:
        # The group's leader is gone. If the group still has members, watch the group instead (polled); else it ended.
        try:
            os.killpg(pid, 0)
        except OSError:
            _program_ended(pid)
        else:
            group_watched.add(pid)


def _poll_watched() -> None:
    from .boss import get_boss
    from .fast_data_types import monotonic

    if kq is not None and watched:
        try:
            events = kq.control(None, 32, 0)
        except OSError:
            events = []
        for ev in events:
            _program_ended(int(ev.ident))
    for pgid in tuple(group_watched):
        try:
            os.killpg(pgid, 0)
        except OSError:
            group_watched.discard(pgid)
            _program_ended(pgid)
    if closing:
        boss = get_boss()
        now = monotonic()
        for wid, deadline in tuple(closing.items()):
            w = boss.window_id_map.get(wid)
            if w is None:
                del closing[wid]
            elif now >= deadline:
                # Something still holds the terminal (a program that detached, say); closing the master hangs it up.
                del closing[wid]
                debug(f'window {wid} still open after the grace time; closing it')
                boss.mark_window_for_close(w)


def _on_window_close(window: Any, watched_pid: int, stopped: list[int]) -> None:
    watched.pop(watched_pid, None)
    group_watched.discard(watched_pid)
    closing.pop(window.id, None)
    hang_up(stopped)


def _adopt_tab(info: dict[str, Any], fds: list[int], os_window_id: int = 0) -> dict[str, Any]:
    global pending
    from .boss import get_boss

    boss = get_boss()
    tm = boss.os_window_map.get(os_window_id) if os_window_id else None
    if tm is None:
        tm = boss.active_tab_manager
    if tm is None:
        tm = boss.os_window_map.get(boss.add_os_window())
    if tm is None:
        for fd in fds:
            os.close(fd)
        return {'ok': False, 'error': 'no OS window'}
    tab = tm.new_tab(empty_tab=True, location='after')
    created = []
    active_window = None
    try:
        layout = info.get('layout') or ''
        if layout:
            with suppress(Exception):
                tab.goto_layout(layout)
        for i, (winfo, fd) in enumerate(zip(info['windows'], fds)):
            winfo = dict(winfo)
            winfo['fd'] = fd
            pending = winfo
            try:
                w = tab.new_window(use_shell=False, cmd=list(winfo.get('cmdline') or ['adopted']),
                                   override_title=winfo.get('title') or None)
            finally:
                pending = None
            w.serialized_id = int(winfo.get('id') or 0)
            created.append(w)
            if winfo.get('is_active'):
                active_window = w
            stopped = [int(p) for p in winfo.get('stopped_pids') or ()]
            fg = os.tcgetpgrp(fd)
            w.actions_on_close.append(lambda window, p=fg, s=stopped: _on_window_close(window, p, s))
            _watch(fg, w.id, stopped)
        state = info.get('layout_state')
        layout_restored = False
        if state:
            try:
                layout_restored = bool(tab.current_layout.unserialize(state, tab.windows))
            except Exception as e:
                log_error(f'kitty-tj adopt: layout state not restored: {e}')
        if info.get('tab_title'):
            tab.set_title(info['tab_title'])
        if active_window is not None:
            tab.set_active_window(active_window)
        tab.relayout()
        tm.set_active_tab(tab)
        boss.focus_os_window(tm.os_window_id, if_needed_only=False)
        sizes = []
        for w in created:
            # the layout set the size (resize_pty); make sure the program redraws even if the size did not change
            with suppress(OSError):
                os.killpg(os.tcgetpgrp(w.child.child_fd), signal.SIGWINCH)
            sizes.append([w.screen.columns, w.screen.lines])
        return {'ok': True, 'tab_id': tab.id, 'window_ids': [w.id for w in created], 'sizes': sizes,
                'layout': tab._current_layout_name, 'layout_restored': layout_restored}
    except Exception as e:
        import traceback
        traceback.print_exc()
        for fd in fds[len(created):]:
            with suppress(OSError):
                os.close(fd)
        if not created:
            with suppress(Exception):
                boss.close_tab_no_confirm(tab)
        return {'ok': False, 'error': repr(e)}


def _process(timer_id: int | None = None) -> None:
    _accept()
    while True:
        try:
            conn, info, fds = incoming.get_nowait()
        except queue.Empty:
            break
        reply = _adopt_tab(info, fds, int(info.get('os_window_id') or pull_target_os_window()))
        with suppress(Exception):
            conn.sendall(json.dumps(reply).encode() + b'\n')
            conn.close()
    _poll_watched()
    _poll_pulls()
    _register_senders()


def _register_senders() -> None:
    # macOS hands a drag to a window only for the pasteboard types it registered, and a tab drag's type names the
    # sending kitty's pid. So every second, the tab drag types of the kittys that have a control socket at
    # /tmp/kitty-<pid> (the only ones a tab can be taken from) are registered on every OS window here.
    global last_scan
    from .boss import get_boss
    from .fast_data_types import monotonic, register_drop_mimes

    now = monotonic()
    if now - last_scan < SCAN_INTERVAL:
        return
    last_scan = now
    mimes = set()
    with suppress(OSError):
        for entry in os.scandir('/tmp'):
            if (m := SENDER_SOCKET_RE.match(entry.name)) and int(m.group(1)) != os.getpid():
                mimes.add(f'application/net.kovidgoyal.kitty-tab-{m.group(1)}')
    boss = get_boss()
    for os_window_id in tuple(registered):
        if os_window_id not in boss.os_window_map:
            del registered[os_window_id]
    for os_window_id in boss.os_window_map:
        have = registered.setdefault(os_window_id, set())
        new = mimes - have
        if new:
            with suppress(Exception):
                if register_drop_mimes(os_window_id, tuple(sorted(new))):
                    have |= new
                    debug(f'registered tab drag types on OS window {os_window_id}: {sorted(new)}')


# The OS window a tab is being pulled into by a drop, so the tab opens where it was dropped.
_pull_targets: list[int] = []


def pull_target_os_window() -> int:
    return _pull_targets[0] if _pull_targets else 0


def _poll_pulls() -> None:
    from .boss import get_boss

    for item in tuple(pulls):
        proc, sender_pid, os_window_id = item
        if proc.poll() is None:
            continue
        pulls.remove(item)
        with suppress(ValueError):
            _pull_targets.remove(os_window_id)
        out = (proc.stdout.read() if proc.stdout else b'').decode('utf-8', 'replace')
        err = (proc.stderr.read() if proc.stderr else b'').decode('utf-8', 'replace')
        debug(f'pull from {sender_pid} finished ({proc.returncode}): {out.strip()} {err.strip()}')
        report: dict[str, Any] = {}
        with suppress(Exception):
            report = json.loads(out)
        if proc.returncode != 0 or not (report.get('kitty_tj_reply') or {}).get('ok'):
            why = report.get('error') or (report.get('kitty_tj_reply') or {}).get('error') or err.strip() or out.strip()
            get_boss().show_error('Moving the tab failed', f'The tab could not be moved from kitty {sender_pid}: {why}')


def sender_socket(sender_pid: int) -> str:
    return f'/tmp/kitty-{sender_pid}'


def sender_kitten_path() -> str:
    'adopt_send.py as a file the other kitty can run: beside this module in a source build, else in the app.'
    beside = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'adopt_send.py')
    if os.path.exists(beside):
        return beside
    from .constants import kitty_exe
    # A frozen build: the macOS app's Contents/Resources/kitty-tj, or share/kitty-tj beside a Linux package's bin/.
    bindir = os.path.dirname(os.path.realpath(kitty_exe()))
    for share in (os.path.join(os.path.dirname(bindir), 'Resources'), os.path.join(os.path.dirname(bindir), 'share')):
        q = os.path.join(share, 'kitty-tj', 'adopt_send.py')
        if os.path.exists(q):
            return q
    return beside


def pull_tab(sender_pid: int, tab_id: int, os_window_id: int) -> None:
    'Called on a drop of a tab from another kitty: run the sending kitten inside it.'
    from .boss import get_boss
    from .constants import kitten_exe

    if sender_pid == os.getpid() or listener is None:
        return
    sock = sender_socket(sender_pid)
    if not os.path.exists(sock):
        get_boss().show_error(
            'Moving the tab failed',
            f'The kitty the tab came from (pid {sender_pid}) has no control socket at {sock}. It needs'
            f' allow_remote_control socket-only and listen_on unix:/tmp/kitty-{{kitty_pid}} in its kitty.conf.')
        return
    kitten = sender_kitten_path()
    env = {k: v for k, v in os.environ.items() if not k.startswith('KITTY_')}
    cmd = [kitten_exe(), '@', '--to', f'unix:{sock}', 'kitten', '--match', 'all', kitten, str(tab_id), socket_path]
    debug(f'pulling tab {tab_id} from {sender_pid}: {cmd}')
    proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
    pulls.append((proc, sender_pid, os_window_id))
    _pull_targets.append(os_window_id)


def foreign_tab_in_drop(drop: dict[str, bytes]) -> tuple[int, int] | None:
    'The (sender pid, tab id) of a tab dragged from another kitty, if the drop holds one.'
    for mime, data in drop.items():
        if (m := TAB_MIME_RE.match(mime)) and int(m.group(1)) != os.getpid():
            with suppress(ValueError):
                return int(m.group(1)), int(data)
    return None


def _cleanup() -> None:
    if socket_path:
        with suppress(OSError):
            os.unlink(socket_path)


def start() -> None:
    global listener, socket_path
    from .fast_data_types import add_timer

    path = os.environ.get('KITTY_TJ_ADOPT_SOCKET') or f'/tmp/kitty-tj-adopt-{os.getpid()}'
    try:
        with suppress(FileNotFoundError):
            os.unlink(path)
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.bind(path)
        os.chmod(path, 0o600)
        s.listen(4)
        s.setblocking(False)
    except OSError as e:
        log_error(f'kitty-tj adopt: cannot listen on {path}: {e}')
        return
    listener, socket_path = s, path
    import atexit
    atexit.register(_cleanup)
    add_timer(_process, 0.1, True)
    debug(f'listening on {path}')
