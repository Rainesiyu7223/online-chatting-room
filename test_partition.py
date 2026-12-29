"""Network cuts between live processes simulated with real socket pairs."""
from contextlib import ExitStack
import time
import unittest
from unittest.mock import patch

from acceptance import settled
from run_server import disconnect
from test_phase8 import LocalRoom


class PartitionTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.room = stack.enter_context(LocalRoom())
        self.a, self.b, self.c = self.room.addresses
        self.nodes = self.room.nodes
        self.isolated = set()

    def start_room(self, addresses):
        for addr in addresses:
            self.room.start(addr, None if addr == self.c else self.c)
            bully = self.nodes[addr].bully
            for method in ("locate", "call"):
                original = getattr(bully, method)

                def routed(dest, *args, src=addr, send=original):
                    if src in self.isolated or dest in self.isolated:
                        raise TimeoutError("partition")
                    return send(dest, *args)

                mock = patch.object(bully, method, routed)
                mock.start()
                self.addCleanup(mock.stop)
        settled(addresses, count=0)

    def cut(self, addr):
        self.isolated.add(addr)
        leader = self.nodes[self.c]
        with leader.lock:
            for dest, peer in list(leader.peers.items()):
                if dest in self.isolated or addr == self.c:
                    disconnect(peer.request)

    def test_isolated_leader_cannot_commit_and_heals(self):
        a, b, c = self.a, self.b, self.c
        self.start_room([c, b, a])
        old = self.nodes[c]
        old.deliver("Alice", "first", "before")
        settled([a, b, c], count=1)
        # A tentative record on the losing side must not prevent rejoin.
        with (patch.object(old.peers[a].outbox, "put_nowait"),
              patch.object(old.peers[b].outbox, "put_nowait")):
            old.deliver("Alice", "stale", "not confirmed")
        self.cut(c)
        settled([a, b], count=1)
        self.assertFalse(old.bully.writable())
        with self.assertRaises(OSError):
            old.deliver("Alice", "bad", "isolated")
        self.nodes[b].deliver("Bob", "winner", "majority")
        settled([a, b], count=2)
        self.assertEqual(old.committed, 1)
        self.isolated.clear()
        settled([a, b, c], count=2)
        for node in self.nodes.values():
            self.assertEqual([m["message_id"] for m in node.history.entries], ["first", "winner"])
            self.assertEqual(node.committed, 2)
        old.deliver("Alice", "stale", "not confirmed")
        settled([a, b, c], count=3)

    def test_two_live_nodes_split_then_recover(self):
        a, c = self.a, self.c
        self.start_room([c, a])
        self.cut(c)
        time.sleep(2.4)  # longer than a grant and a retry
        for node in self.nodes.values():
            self.assertFalse(node.bully.writable())
            with self.assertRaises(OSError):
                node.deliver("Alice", "bad", "isolated")
            self.assertEqual(len(node.history), 0)
        self.isolated.clear()
        settled([a, c], count=0)
        self.nodes[c].deliver("Alice", "first", "healed")
        settled([a, c], count=1)

    def test_silent_lease_loss_fences_writes_before_tcp_close(self):
        self.start_room([self.c, self.a])
        old = self.nodes[self.c]
        replica = self.nodes[self.a]
        with patch.object(replica, "send_upstream"):
            self.assertTrue(old.election_needed.wait(2))
            with self.assertRaises(OSError):
                old.deliver("Alice", "late", "late")
            self.assertEqual(len(old.history), 0)

    def test_observer_cannot_replace_a_lost_vote(self):
        a, b, c = self.a, self.b, self.c
        self.start_room([c, b, a])
        observer = (c[0], c[1] + 1)
        self.room.start(observer, c)
        old = self.nodes[c]
        self.assertNotIn(observer, old.bully.voters)
        self.assertEqual(self.nodes[observer].bully.voters, old.bully.voters)
        self.cut(a)
        self.cut(b)
        self.assertTrue(old.election_needed.wait(2))
        with self.assertRaises(OSError):
            old.deliver("Alice", "bad", "observer is not a voter")

    def test_partial_handshake_does_not_count_as_vote(self):
        from protocol import encode, receive
        a, c = self.a, self.c
        self.start_room([c, a])
        old = self.nodes[c]
        with self.room.connect(c, 2) as sock, sock.makefile("rb") as stream:
            sock.sendall(encode(dict(type="PEER", node=self.b, session="b"*32)))
            self.assertEqual(receive(stream)["type"], "READY")
            self.cut(a)
            self.assertTrue(old.election_needed.wait(2))
            self.assertNotIn(self.b, old.bully.voters)
            self.assertFalse(old.bully.writable())
