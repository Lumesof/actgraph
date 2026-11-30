from __future__ import annotations

import logging
import unittest

from lumecode.actgraph.lumectl.auth.loopback import shouldUseLoopback
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

_LINUX_DESKTOP = {"DISPLAY": ":0"}


class AuthLoopbackDecisionTest(unittest.TestCase):
    def test_decisionTable(self) -> None:
        # (name, environ, platform, noBrowser, expected)
        cases = [
            ("linux desktop with X11", {"DISPLAY": ":0"}, "linux", False, True),
            ("linux desktop with Wayland", {"WAYLAND_DISPLAY": "wayland-0"}, "linux", False, True),
            ("linux without a display", {}, "linux", False, False),
            ("linux with empty DISPLAY", {"DISPLAY": ""}, "linux", False, False),
            ("macOS without DISPLAY", {}, "darwin", False, True),
            ("windows without DISPLAY", {}, "win32", False, False),
            (
                "windows with a desktop-looking environment",
                {"DISPLAY": ":0", "WAYLAND_DISPLAY": "wayland-0", "BROWSER": "firefox"},
                "win32",
                False,
                False,
            ),
            ("--no-browser on a desktop", _LINUX_DESKTOP, "linux", True, False),
            ("--no-browser on macOS", {}, "darwin", True, False),
            (
                "SSH_CONNECTION with forwarded X",
                {**_LINUX_DESKTOP, "SSH_CONNECTION": "10.0.0.1 5000 10.0.0.2 22"},
                "linux",
                False,
                False,
            ),
            ("SSH_TTY with forwarded X", {**_LINUX_DESKTOP, "SSH_TTY": "/dev/pts/3"}, "linux", False, False),
            ("SSH_CONNECTION on macOS", {"SSH_CONNECTION": "10.0.0.1 5000 10.0.0.2 22"}, "darwin", False, False),
            (
                "VS Code Remote IPC hook",
                {**_LINUX_DESKTOP, "VSCODE_IPC_HOOK_CLI": "/run/user/1000/vscode-ipc.sock"},
                "linux",
                False,
                False,
            ),
            (
                "VS Code BROWSER helper",
                {
                    **_LINUX_DESKTOP,
                    "BROWSER": "/home/u/.vscode-server/bin/abc/bin/helpers/browser.sh",
                },
                "linux",
                False,
                False,
            ),
            (
                "VS Code BROWSER helper, mixed case",
                {"BROWSER": "/opt/VSCode/helpers/browser.sh"},
                "darwin",
                False,
                False,
            ),
            ("ordinary BROWSER", {**_LINUX_DESKTOP, "BROWSER": "firefox"}, "linux", False, True),
            ("empty SSH_CONNECTION is unset", {**_LINUX_DESKTOP, "SSH_CONNECTION": ""}, "linux", False, True),
        ]
        for name, environ, platform, noBrowser, expected in cases:
            with self.subTest(case=name):
                self.assertEqual(shouldUseLoopback(environ, platform, noBrowser), expected)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    runTests()
