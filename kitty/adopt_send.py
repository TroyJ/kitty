# kitty-tj (Troy's fork): the sending half of moving a tab from another kitty into kitty-tj. This file is a no-UI
# kitten run INSIDE THE SENDING KITTY (stock kitty 0.51.1 or later; it uses only Boss, Tab and Window), started by
# kitty-tj when a tab is dropped on it (kitty/adopt.py):
#
#   kitten @ --to unix:/tmp/kitty-<sender pid> kitten --match all <this file> <tab id> <kitty-tj adopt socket>
#
# For each window of the tab it takes the pty master (window.child.child_fd), and SIGSTOPs every process of that
# window's session that is not in the terminal's foreground process group (on macOS the session leader
# /usr/bin/login, and the shell when a program runs under it). It sends all the masters to kitty-tj in one message
# (SCM_RIGHTS) with a JSON description of the tab, and when kitty-tj answers ok, closes the tab here. Closing a
# window makes kitty SIGHUP the process group of the process it started (child-monitor.c, hangup()); the stopped
# processes keep that SIGHUP pending, so the program keeps running in kitty-tj. On failure everything stopped is
# continued and the tab stays. Prints a JSON report.
import json
import os
import signal
import socket
import subprocess
from typing import Any


def main(args: list[str]) -> str:
    return ''


def session_procs(sid: int) -> list[dict[str, Any]]:
    out = subprocess.run(['ps', '-axo', 'pid=,ppid=,pgid=,stat=,command='], capture_output=True, text=True).stdout
    ans = []
    for line in out.splitlines():
        parts = line.split(None, 4)
        if len(parts) < 5:
            continue
        pid = int(parts[0])
        try:
            if os.getsid(pid) != sid:
                continue
        except OSError:
            continue
        ans.append({'pid': pid, 'ppid': int(parts[1]), 'pgid': int(parts[2]), 'stat': parts[3], 'cmd': parts[4][:120]})
    return ans


def handle_result(args: list[str], answer: str, target_window_id: int, boss: Any) -> str:
    tab_id, sock_path = int(args[1]), args[2]
    report: dict[str, Any] = {'tab_id': tab_id, 'sender_pid': os.getpid()}
    tab = boss.tab_for_id(tab_id)
    if tab is None:
        # The sending kitty treats a tab dropped outside itself as "move it to a new OS window" (Boss._move_tab_to, in
        # on_drag_source_finished), and does that before this kitten runs: the windows are now in a new tab, with a
        # new id, made active, alone in a new OS window.
        t = boss.active_tab
        tm = boss.active_tab_manager
        if t is not None and tm is not None and t.id > tab_id and len(tm.tabs) == 1:
            tab = t
            report['followed_detached_tab'] = t.id
    if tab is None:
        report['error'] = f'no tab {tab_id}'
        return json.dumps(report)
    windows = [w for w in tab if w.child.child_fd is not None and w.child.pid]
    if not windows:
        report['error'] = 'the tab has no window with a terminal'
        return json.dumps(report)
    stopped_all: list[int] = []
    infos: list[dict[str, Any]] = []
    dups: list[int] = []
    try:
        for w in windows:
            fd, leader = w.child.child_fd, w.child.pid
            sid = os.getsid(leader)
            fg = os.tcgetpgrp(fd)
            procs = session_procs(sid)
            stopped = []
            for p in procs:
                if p['pgid'] != fg:
                    os.kill(p['pid'], signal.SIGSTOP)
                    stopped.append(p['pid'])
            stopped_all.extend(stopped)
            dups.append(os.dup(fd))
            infos.append({
                'id': w.id, 'pid': leader, 'title': w.title, 'cwd': w.child.current_cwd or w.child.cwd,
                'cmdline': w.child.cmdline, 'stopped_pids': stopped, 'foreground_pgrp': fg,
                'is_active': w is tab.active_window, 'procs': procs,
            })
        layout_state: dict[str, Any] = {}
        try:
            layout_state = tab.current_layout.serialize(tab.windows)
        except Exception as e:
            report['layout_state_error'] = repr(e)
        msg = {'version': 1, 'tab_title': tab.name or '', 'title': tab.title, 'layout': tab._current_layout_name,
               'layout_state': layout_state, 'windows': [{k: v for k, v in i.items() if k != 'procs'} for i in infos]}
        report['windows'] = infos
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(10)
        try:
            s.connect(sock_path)
            socket.send_fds(s, [json.dumps(msg).encode()], dups)
            reply = b''
            while not reply.endswith(b'\n'):
                chunk = s.recv(4096)
                if not chunk:
                    break
                reply += chunk
            report['kitty_tj_reply'] = json.loads(reply or b'null')
        finally:
            s.close()
    except Exception as e:
        report['error'] = repr(e)
    finally:
        for d in dups:
            os.close(d)
    if (report.get('kitty_tj_reply') or {}).get('ok'):
        for w in windows:
            boss.mark_window_for_close(w)
        report['closed_in_sender'] = True
    else:
        for pid in stopped_all:
            try:
                os.kill(pid, signal.SIGCONT)
            except OSError:
                pass
        report['continued_after_failure'] = stopped_all
    return json.dumps(report)


handle_result.no_ui = True  # type: ignore
