#!/usr/bin/env python
# License: GPLv3 Copyright: 2026, Troy Jezewski

from kitty.launch_environment import LAUNCHD_PATH, restrict_launch_environment
from kitty.options.types import defaults

from .base import BaseTest


class TestLaunchEnvironment(BaseTest):
    def test_restrict_launch_environment(self):
        base = {'HOME': '/h', 'PATH': '/leaked/bin', 'SSH_AUTH_SOCK': '/s', 'XPC_FLAGS': '1', 'LEAK': 'x', 'KITTY_CONFIG_DIRECTORY': '/c', 'KITTY_PID': '1'}

        def t(patterns, expected, env=base):
            env = dict(env)
            removed = restrict_launch_environment(patterns, env)
            self.ae(env, expected)
            return set(removed)

        self.ae(defaults.macos_launch_environment, '*')
        self.ae(t(defaults.macos_launch_environment, base), set())
        self.ae(t('LEAK *', base), set())
        kept = {'HOME': '/h', 'KITTY_CONFIG_DIRECTORY': '/c', 'PATH': LAUNCHD_PATH}
        self.ae(t('SSH_AUTH_SOCK XPC_*', kept | {'SSH_AUTH_SOCK': '/s', 'XPC_FLAGS': '1'}), {'PATH', 'LEAK', 'KITTY_PID'})
        t('', kept)
        t('PATH', kept | {'PATH': '/leaked/bin'})
        # matching is case sensitive
        t('leak', kept)
