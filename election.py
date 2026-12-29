"""Bully priority with majority fencing for up to three voting servers."""
import ipaddress
import socket
import threading
import time

from discovery import endpoint
from history import History
from protocol import encode, receive

# Only relative clock rates matter. The grantor waits longer than the
# requester's deadline, which starts BEFORE sending the request.
LEASE = 1.0
HOLD = 1.4
CONTROL = {"LOCATE", "ELECTION", "RECOVER", "COORDINATOR"}
ERRORS = (OSError, EOFError, ValueError)


def priority(addr):
    return int(ipaddress.IPv4Address(addr[0])), addr[1]


def snapshot(history):
    return history.entries + list(history.pending.values())


def reconcile(batches):
    log = History()
    for batch in batches:
        for msg in batch:
            log.append(msg)
    if log.pending:
        raise ValueError("Missing sequence in surviving logs")
    return log


class Bully:
    def __init__(self, server):
        self.server = server
        self.me = server.server_address
        self.target = None
        self.term = 0
        self.recovering = {}
        # Unlike the active view, this roster never shrinks after a failure.
        self.voters = {self.me: server.room_id}
        self.hold_until = self.admission_until = 0.0
        self.enabled = False
        self.wake = threading.Event()

    def roster_frame(self):
        return [[addr, sid] for addr, sid in self.voters.items()]

    def learn(self, frame, view, sessions):
        voters = {endpoint(addr): sid for addr, sid in frame.get("voters", zip(view, sessions))}
        if (len(voters) > 3 or view[0] not in voters
                or (len(self.voters) > 1 and not self.voters.keys() <= voters.keys())
                or any(voters[a] != sid for a, sid in zip(view, sessions) if a in voters)):
            raise ValueError("Incompatible voter roster")
        self.voters = voters

    def preferred(self):
        return max((a for a in self.server.view if a in self.voters), key=priority)

    def writable(self):
        """Under server.lock. The node itself contributes one vote."""
        s = self.server
        if s.closed or s.election_needed.is_set():
            return False
        now = time.monotonic()
        if s.leader:
            return not self.enabled or now < self.hold_until
        if len(self.voters) == 1:
            return True
        votes = 1 + sum(addr in self.voters and peer in s.clients
                        and (not self.enabled or peer.deadline > now)
                        for addr, peer in s.peers.items())
        return votes > len(self.voters) // 2

    def renew(self):
        s = self.server
        while not s.stopped.wait(.25):
            with s.lock:
                if s.election_needed.is_set() or len(self.voters) == 1:
                    continue
                if s.leader:
                    if time.monotonic() >= self.hold_until:
                        self.pause("Coordinator lease expired")
                    continue
                if not self.writable():
                    # A newly elected coordinator waits briefly for SYNCED.
                    if time.monotonic() >= self.admission_until:
                        self.pause("No voting majority")
                        for peer in list(s.peers.values()):
                            try:
                                peer.request.shutdown(socket.SHUT_RDWR)
                            except OSError:
                                pass
                    continue
                s.fanout([dict(type="LEASE", term=self.term, sent=time.monotonic())], peers=True)

    def locate(self, addr):
        with socket.create_connection(addr, timeout=.4) as sock, sock.makefile("rb") as stream:
            sock.sendall(encode(dict(type="LOCATE", cluster=self.server.cluster_id)))
            return receive(stream)

    def start(self):
        s = self.server
        with s.lock:
            self.enabled = True
            self.check_view()
        threading.Thread(target=self.renew, daemon=True).start()
        threading.Thread(target=self.run, name="bully", daemon=True).start()

    def check_view(self):
        # The view only contains admitted, synchronized members.
        s = self.server
        if self.enabled and not s.closed and s.view and s.view[0] != self.preferred():
            self.wake.set()

    def pause(self, reason):
        # Caller holds server.lock. Keep local clients and the last membership.
        s = self.server
        if s.closed or s.election_needed.is_set():
            return
        s.failure = reason
        s.election_needed.set()
        if s.upstream:
            try:
                s.upstream.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.wake.set()
        print(f"{self.me} election: {reason}", flush=True)

    def handle(self, msg, sock):
        s = self.server
        if msg["type"] == "LOCATE":
            with s.lock:
                if msg.get("cluster") != s.cluster_id or s.closed:
                    return
                reply = dict(type="LOCATION", session=s.room_id, term=self.term,
                             active=not s.leader and self.writable(), view=s.view)
            sock.sendall(encode(reply))
            return
        addr = endpoint(msg.get("node"))
        kind = msg["type"]
        term = msg.get("term")
        with s.lock:
            if (not self.enabled or s.closed or self.me not in self.voters or addr == self.me
                    or msg.get("recipient") != s.room_id or type(term) is not int
                    or not isinstance(msg.get("session"), str)):
                return
            # Retain sessions across a temporary disconnect.
            known = self.voters.get(addr)
            if known != msg["session"]:
                return
            if kind == "ELECTION":
                if priority(addr) >= priority(self.me):
                    return
                # A lost COORDINATOR must not start another term while the
                # elected server is waiting for this same voter's SYNCED.
                waiting = (not s.election_needed.is_set() and addr in self.recovering
                           and time.monotonic() < self.admission_until)
                if (not s.leader and (self.writable() or waiting)
                        and self.preferred() == self.me):
                    reply = dict(type="COORDINATOR", term=self.term)
                else:
                    self.pause("Higher priority requested")
                    reply = dict(type="OK")
                records = []
            elif priority(addr) <= priority(self.me) or term < self.term:
                return
            elif kind == "RECOVER":
                self.pause("Synchronizing surviving logs")
                if time.monotonic() < self.hold_until:
                    return
                self.term = term
                records = snapshot(s.history)
                reply = dict(type="LOG", count=len(records))
            else:
                if not s.election_needed.is_set() or term != self.term:
                    return
                self.target = addr
                self.wake.set()
                reply, records = dict(type="ACK"), []
        sock.settimeout(4)
        sock.sendall(encode(reply))
        for record in records:
            sock.sendall(encode(record))

    def call(self, addr, session, kind, term):
        s = self.server
        with socket.create_connection(addr, timeout=1) as sock, sock.makefile("rb") as stream:
            sock.sendall(encode(dict(type=kind, node=self.me, term=term,
                                     session=s.room_id, recipient=session)))
            reply = receive(stream)
            if kind != "RECOVER":
                return reply
            count = reply.get("count")
            if reply.get("type") != "LOG" or type(count) is not int or count < 0:
                raise ValueError("Invalid recovery response")
            sock.settimeout(4)
            try:
                return [receive(stream) for _ in range(count)]
            except (OSError, EOFError) as exc:
                raise ValueError("Incomplete surviving log") from exc

    def run(self):
        s = self.server
        while not s.stopped.is_set():
            if not self.wake.wait(.25):
                continue
            self.wake.clear()
            if s.stopped.wait(.15):
                return
            with s.lock:
                if s.closed:
                    return
                if not s.election_needed.is_set():
                    if s.view[0] == self.preferred():
                        continue
                    self.pause("Higher priority member synchronized")
                self.wake.clear()
                if time.monotonic() < self.hold_until:
                    self.wake.set()
                    continue
                target, self.target = self.target, None
                roster = dict(self.voters)
                term = self.term
            try:
                if target:
                    s.rejoin(target, term)
                else:
                    self.round(roster, term)
            except ERRORS as exc:
                print(f"{self.me} recovery paused: {exc}", flush=True)
            if s.election_needed.is_set():
                self.wake.wait(.8)
                self.wake.set()

    def round(self, roster, term):
        s = self.server
        # After healing, even an isolated high-priority ex-leader first
        # catches up from the live majority before competing again.
        for addr in roster:
            if addr == self.me:
                continue
            try:
                info = self.locate(addr)
            except ERRORS:
                continue
            if info.get("active") and list(self.me) not in info["view"] and info["term"] >= term:
                s.rejoin(addr, info["term"])
                return
        if self.me not in roster:
            return  # Non-voting replicas only follow an active coordinator.
        higher = [a for a in roster if priority(a) > priority(self.me)]
        for addr in sorted(higher, key=priority, reverse=True):
            try:
                reply = self.call(addr, roster[addr], "ELECTION", term)
            except ERRORS:
                continue
            if reply.get("type") == "OK":
                return  # The worker retries if COORDINATOR never arrives.
            if reply.get("type") == "COORDINATOR":
                s.rejoin(addr, reply["term"])
                return
        with s.lock:
            if self.target or self.term != term or s.closed:
                return
            term += 1
            batches = [snapshot(s.history)]
        survivors = {}
        for addr, sid in roster.items():
            if addr == self.me or addr in higher:
                continue
            try:
                records = self.call(addr, sid, "RECOVER", term)
            except (OSError, EOFError):
                continue
            batches.append(records)
            survivors[addr] = sid
        if len(survivors) + 1 <= len(roster) // 2:
            return
        merged = reconcile(batches)
        with s.lock:
            if s.closed or self.target or self.term != term - 1:
                return
            self.admission_until = time.monotonic() + 2
            self.recovering = survivors.copy()
            # With other survivors, wait for their SYNCED before exposing
            # a tentative tail that may exist only on this candidate.
            boundary = s.committed if survivors else len(merged)
            s.install(merged, None, (self.me,), [s.room_id], term, boundary)
        print(f"Leader {self.me} term {term}, recovered #{len(merged)}", flush=True)
        for addr, sid in survivors.items():
            try:
                self.call(addr, sid, "COORDINATOR", term)
            except ERRORS:
                continue
