"""Run independent election workers over socket pairs with a local address registry."""
import socket
import time
import unittest
from unittest.mock import patch

from election import priority, reconcile
from run_server import ChatServer
from test_phase3 import message
from test_phase4 import LEADER as A, FIRST as B, SECOND as C


class ElectionTests(unittest.TestCase):
    def setUp(self):
        self.nodes = {}
        for mock in (patch.object(ChatServer, "server_bind"), patch.object(ChatServer, "server_activate"),
                     patch("socket.create_connection", self.connect)):
            mock.start()
            self.addCleanup(mock.stop)
        self.addCleanup(self.close_all)

    def close_all(self):
        for server in self.nodes.values():
            server.server_close()

    def connect(self, address, timeout):
        target = self.nodes.get(address)
        if target is None or target.closed:
            raise ConnectionRefusedError
        a, b = socket.socketpair()
        a.settimeout(timeout)
        target.process_request(b, ("127.0.0.1", 1234))
        return a

    def start(self, addr, leader=None):
        server = ChatServer(addr, leader)
        self.nodes[addr] = server
        server.bully.start()
        return server

    def wait(self, condition):
        until = time.monotonic() + 5
        while not condition():
            if time.monotonic() > until:
                self.fail([(k, v.view, v.leader, v.failure, v.bully.term) for k, v in self.nodes.items()])
            time.sleep(.02)

    def stable(self, leader, *peers):
        view = (leader, *sorted(peers))
        self.wait(lambda: all(self.nodes[k].view == view and not self.nodes[k].election_needed.is_set()
                              and self.nodes[k].leader == (None if k == leader else leader)
                              for k in view))

    def test_priority_and_conflicts(self):
        self.assertGreater(priority(("10.0.0.10", 5002)), priority(("10.0.0.9", 6000)))
        self.assertGreater(priority(C), priority(B))
        for batches in [[[message(2)]], [[message(1)], [dict(message(1), content="conflict")]]]:
            with self.assertRaises(ValueError):
                reconcile(batches)
        self.assertEqual(len(reconcile([[message(2)], [message(1)]])), 2)

    def test_join_takeover_crash_and_restart(self):
        a = self.start(A)
        a.deliver("Alice", "first", "hello")
        b = self.start(B, A)
        self.stable(B, A)
        c = self.start(C, B)
        self.stable(C, A, B)
        # One surviving replica has the last frame, but the next winner lacks it.
        with a.lock:
            a.history.append(message(2))
        c.server_close()
        self.stable(B, A)
        self.assertEqual(b.history.entries[1], message(2))
        a.publish("Alice", dict(type="CHAT", message_id="2", content="retry"))
        a.publish("Alice", dict(type="CHAT", message_id="three", content="next"))
        self.wait(lambda: len(a.history) >= 3)
        self.assertEqual(a.history.entries, b.history.entries)
        self.assertEqual([m["message_id"] for m in b.history.entries], ["first", "2", "three"])
        c = self.start(C, B)
        self.stable(C, A, B)
        self.assertEqual(c.history.entries, a.history.entries)

    def test_parallel_join_and_two_crashes(self):
        a = self.start(A)
        b = self.start(B, A)
        c = self.start(C, A)
        self.stable(C, A, B)
        c.server_close()
        b.server_close()
        self.wait(lambda: a.election_needed.is_set())
        time.sleep(2)
        self.assertFalse(a.bully.writable())
        with self.assertRaises(OSError):
            a.publish("Alice", dict(type="CHAT", message_id="again", content="ok"))
        self.assertEqual(len(a.history), 0)

    def test_lost_announcement_and_second_election(self):
        a = self.start(A)
        b = self.start(B, A)
        self.stable(B, A)
        original = b.bully.call
        def drop(addr, session, kind, term):
            if kind == "COORDINATOR":
                raise OSError("dropped")
            return original(addr, session, kind, term)
        c = self.start(C, B)
        self.stable(C, A, B)
        with patch.object(b.bully, "call", side_effect=drop):
            c.server_close()
            self.stable(B, A)
        self.assertEqual(a.bully.term, b.bully.term)

    def test_heartbeat_timeout_when_leader_unreachable(self):
        c = self.start(C)
        b = self.start(B, C)
        a = self.start(A, C)
        self.stable(C, A, B)
        # TCP still open, but the old Leader cannot answer election probes.
        self.nodes.pop(C)
        self.addCleanup(c.server_close)
        for node in (a, b):
            with node.lock:
                node.monitor.started[C] -= 6
            node.check_timeouts()
        self.stable(B, A)
        self.assertEqual(a.bully.term, b.bully.term)

    def test_existing_terminal_survives_election(self):
        from protocol import encode, receive
        c = self.start(C)
        a = self.start(A, C)
        self.start(B, C)
        self.stable(C, A, B)
        with self.connect(A, 4) as client, client.makefile("rb") as stream:
            client.sendall(encode(dict(type="JOIN", username="Bob")))
            self.assertEqual(receive(stream)["type"], "WELCOME")
            for number in (1, 2):
                if number == 2:
                    c.server_close()
                    self.stable(B, A)
                client.sendall(encode(dict(type="CHAT", message_id=str(number), content="hello")))
                self.assertEqual(receive(stream)["seq"], number)
        self.assertFalse(a.closed)
