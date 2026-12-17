#!/usr/bin/env python
# License: GPLv3 Copyright: 2026, Troy Jezewski

# The macos_launch_environment option. The open command passes the environment of whatever ran it on to the application
# it starts, so a kitty.app started by a script, or from a shell inside another program, would otherwise hand that
# program's variables to every window for as long as kitty runs.

import os
from collections.abc import MutableMapping
from fnmatch import fnmatchcase

# The PATH launchd gives an application started from the Dock
LAUNCHD_PATH = '/usr/bin:/bin:/usr/sbin:/sbin'
# Read by kitty itself, some of them only after startup
ALWAYS_KEPT = frozenset({
    'HOME', 'USER', 'LOGNAME', 'SHELL', 'TMPDIR',
    'KITTY_CONFIG_DIRECTORY', 'KITTY_CACHE_DIRECTORY', 'KITTY_RUNTIME_DIRECTORY', 'SSL_CERT_FILE',
})  # fmt: skip


def restrict_launch_environment(patterns: str, env: MutableMapping[str, str] = os.environ) -> tuple[str, ...]:
    # Remove from env every variable whose name matches none of the space separated glob patterns, returns their names
    pats = patterns.split()
    if '*' in pats:
        return ()
    removed = tuple(k for k in env if k not in ALWAYS_KEPT and not any(fnmatchcase(k, p) for p in pats))
    for k in removed:
        del env[k]
    env.setdefault('PATH', LAUNCHD_PATH)
    return removed
