"""Launcher behavior without opening windows or binding network ports."""
import unittest
from unittest.mock import Mock, patch

import run_cluster as launcher

A = "192.168.1.10"
B = "192.168.1.20"


def child():
    process = Mock()
    process.poll.return_value = None
    return process


class LauncherTests(unittest.TestCase):
    def commands(self, *args):
        with patch("sys.argv", ["run_cluster.py", *args]), patch.object(launcher, "check_ports"), \
                patch.object(launcher, "show_status"), patch.object(launcher, "wait_ready"), \
                patch("subprocess.Popen", side_effect=lambda *a, **k: child()) as spawn, \
                patch("webbrowser.open") as browser, patch("builtins.input", return_value="quit"):
            launcher.main()
            return [call.args[0] for call in spawn.call_args_list], browser

    def test_local(self):
        calls, browser = self.commands()
        self.assertEqual(len(calls), 3)
        self.assertIn("--bootstrap", calls[0])
        self.assertTrue(all("--lan" not in call for call in calls))
        browser.assert_not_called()

    def test_hosts(self):
        with patch.object(launcher, "lan_address", return_value=A):
            calls, browser = self.commands("--lan", "A")
        self.assertEqual(len(calls), 2)
        self.assertIn("--bootstrap", calls[0])
        self.assertIn("--discover", calls[1])
        self.assertTrue(all("--lan" in call and A in call for call in calls))
        browser.assert_called_once_with("http://127.0.0.1:8080", new=2)
        calls, browser = self.commands("--lan", "b", "--host", B)
        self.assertEqual(len(calls), 1)
        self.assertTrue(all(arg in calls[0] for arg in ("--discover", "--lan", B, "5004", "8082")))
        browser.assert_called_once_with("http://127.0.0.1:8082", new=2)
        calls, browser = self.commands("--lan", "a", "--host", A, "--rejoin", "--no-browser")
        self.assertTrue(all("--discover" in cmd for cmd in calls))
        browser.assert_not_called()

    def test_remote_priority_and_local_control(self):
        config = launcher.Config(B, "b")
        process = child()
        children = {5004: process}
        data = dict(online=True, port=5004, room="demo", view=[[B, 5004], [A, 5002], [A, 5003]])
        with patch.object(launcher, "status", return_value=data), patch.object(launcher, "launch") as start:
            self.assertEqual(launcher.wait_ready(children, None, config), "demo")
            launcher.command("crash 5002", children, config)
            process.kill.assert_not_called()
            launcher.command("crash 5004", children, config)
            process.kill.assert_called_once()
            self.assertFalse(children)
            launcher.command("start 5004", children, config)
            start.assert_called_once_with(5004, config)

    def test_remote_leader_on_a(self):
        config = launcher.Config(A, "b")
        data = dict(online=True, port=5004, room="demo", view=[[B, 5003], [B, 5002], [A, 5004]])
        with patch.object(launcher, "status", return_value=data):
            self.assertEqual(launcher.wait_ready({5004: child()}, None, config), "demo")
            data["view"] = [[A, 5004]]
            last = child()
            launcher.command("crash 5004", {5004: last}, config)
            last.kill.assert_not_called()

    def test_address_selection(self):
        with patch.object(launcher.sys, "platform", "darwin"), patch("subprocess.check_output", return_value=A+"\n"):
            self.assertEqual(launcher.lan_address(), A)
        with patch.object(launcher.sys, "platform", "win32"), patch("socket.socket") as probe:
            probe.return_value.__enter__.return_value.getsockname.return_value = (B, 12345)
            self.assertEqual(launcher.lan_address(), B)
        for bad in ["127.0.0.1", "0.0.0.0", "224.1.1.1"]:
            with self.assertRaises(ValueError):
                launcher.lan_address(bad)

    def test_lan_discovery_reaches_local_and_remote_servers(self):
        import socket
        import discovery
        with patch("socket.socket") as factory:
            udp = factory.return_value.__enter__.return_value
            udp.recvfrom.side_effect = socket.timeout
            self.assertEqual(discovery.discover(5050, True, (A, 5003)), [])
            self.assertEqual([call.args[1] for call in udp.sendto.call_args_list],
                             [(A, 5050), ("255.255.255.255", 5050)])
