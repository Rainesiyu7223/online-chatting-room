"""Heartbeat tests with deterministic clocks and real TCP-handler streams."""
import socket
import time
import unittest
from unittest.mock import patch

import heartbeat
from run_server import ChatServer
from test_phase4 import LEADER, FIRST, SECOND


class HeartbeatTests(unittest.TestCase):
    def setUp(self):
        for method in ("server_bind", "server_activate"):
            mock = patch.object(ChatServer, method)
            mock.start()
            self.addCleanup(mock.stop)
        self.leader = ChatServer(LEADER)
        self.addCleanup(self.leader.server_close)

    def follow(self, address=FIRST):
        local, remote = socket.socketpair()
        local.settimeout(2)
        self.leader.process_request(remote, ("127.0.0.1", 1234))
        with patch("socket.create_connection", return_value=local):
            follower = ChatServer(address, LEADER)
        self.addCleanup(follower.server_close)
        return follower

    def wait_for(self, condition):
        until = time.monotonic() + 3
        while not condition() and time.monotonic() < until:
            time.sleep(.01)
        self.assertTrue(condition())

    def test_loss_then_recovery_and_stale_packets(self):
        leader = self.leader
        follower = self.follow()
        monitor = leader.monitor
        start = monitor.started[FIRST]
        with patch("heartbeat.time.monotonic", return_value=start + 4) as clock:
            leader.check_timeouts()
            self.assertIn(FIRST, leader.view)
            packet = follower.monitor.frame(0)
            monitor.receive(FIRST, packet)
            clock.return_value += 4
            monitor.receive(FIRST, packet)
            monitor.receive(SECOND, packet)
            monitor.receive(FIRST, b"bad")
            monitor.receive(FIRST, heartbeat.Monitor(FIRST, "x"*32).frame(100))
            self.assertEqual(monitor.last, {FIRST: (start + 4, 1, 0)})
            leader.check_timeouts()
            self.assertIn(FIRST, leader.view)
            monitor.receive(FIRST, follower.monitor.frame(0))
            self.assertEqual(monitor.last[FIRST][1], 2)

    def test_silent_follower_evicted_and_can_rejoin(self):
        a = self.follow()
        b = self.follow(SECOND)
        leader = self.leader
        self.wait_for(lambda: a.view == b.view)
        with leader.lock:
            leader.monitor.started[FIRST] -= 6
            leader.monitor.receive(SECOND, b.monitor.frame(0))
        leader.check_timeouts()
        self.wait_for(lambda: a.closed and b.view == (LEADER, SECOND))
        self.assertFalse(leader.closed)
        self.assertFalse(leader.election_needed.is_set())
        c = self.follow()
        leader.monitor.receive(FIRST, a.monitor.frame(0))
        self.assertNotIn(FIRST, leader.monitor.last)
        leader.monitor.receive(FIRST, c.monitor.frame(0))
        self.assertIn(FIRST, leader.monitor.last)

    def test_silent_leader_pauses_follower(self):
        follower = self.follow()
        with follower.lock:
            follower.monitor.started[LEADER] -= 6
        follower.check_timeouts()
        self.assertTrue(follower.election_needed.is_set())
        self.assertTrue(follower.closed)
        self.assertEqual(follower.view, ())
        with self.assertRaises(OSError):
            follower.publish("Alice", dict(type="CHAT", message_id="1", content="hello"))
        self.assertEqual(len(follower.history), 0)

    def test_missing_tail_repaired_without_next_message(self):
        for i in range(19):
            self.leader.deliver("Alice", str(i), "history")
        follower = self.follow()
        # Simulate one omitted application frame, with TCP still usable for NACK.
        with self.leader.lock:
            self.leader.history.append(dict(type="MESSAGE", message_id="20", seq=20,
                                            content="last", username="Alice"))
            beat = self.leader.monitor.frame(20)
        with follower.lock:
            self.assertEqual(len(follower.history), 19)
            self.assertIsNone(follower.history.gap())
            follower.monitor.receive(LEADER, beat)
        self.wait_for(lambda: len(follower.history) == 20)
        self.assertEqual(follower.history.entries, self.leader.history.entries)
        with patch.object(follower, "send_upstream") as send:
            follower.request_gap()
            send.assert_not_called()

    def test_worker_datagrams(self):
        # Exercise the actual timer and receive loop over connected local datagrams.
        follower = self.follow()
        a, b = socket.socketpair(type=socket.SOCK_DGRAM)

        class Link:
            def __init__(self, sock, address, remote):
                self.sock, self.address, self.remote = sock, address, remote

            def bind(self, addr):
                if addr != self.address:
                    raise ValueError(addr)

            def settimeout(self, timeout):
                self.sock.settimeout(timeout)

            def sendto(self, data, target):
                if target != self.remote:
                    raise ValueError(target)
                return self.sock.send(data)

            def recvfrom(self, size):
                return self.sock.recv(size), self.remote

            def __enter__(self):
                return self

            def __exit__(self, *args):
                self.sock.close()

        with patch("heartbeat.socket.socket", side_effect=[Link(a, LEADER, FIRST), Link(b, FIRST, LEADER)]):
            workers = [heartbeat.start(node) for node in (self.leader, follower)]
        try:
            self.wait_for(lambda: FIRST in self.leader.monitor.last and LEADER in follower.monitor.last)
            self.wait_for(lambda: self.leader.monitor.last[FIRST][1] > 1)
        finally:
            follower.stop_links()
            self.leader.stop_links()
            for worker in workers:
                worker.join(1)
                self.assertFalse(worker.is_alive())
