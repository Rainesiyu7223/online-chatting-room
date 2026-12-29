"""Bully for a trusted, connected LAN with crash-stop failures."""
import ipaddress
import socket
import threading

from discovery import endpoint
from history import History
from protocol import encode, receive

CONTROL = {"ELECTION", "RECOVER", "COORDINATOR"}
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
        self.departed = {}
        self.enabled = False
        self.wake = threading.Event()

    def start(self):
        s = self.server
        with s.lock:
            self.enabled = True
            self.check_view()
        threading.Thread(target=self.run, name="bully", daemon=True).start()

    def check_view(self):
        # The view only contains admitted, synchronized members.
        s = self.server
        if self.enabled and not s.closed and s.view and s.view[0] != max(s.view, key=priority):
            self.wake.set()

    def pause(self, reason):
        # Caller holds server.lock. Keep local clients and the last membership.
        s = self.server
        if s.closed or s.election_needed.is_set():
            return
        s.failure = reason
        s.election_needed.set()
        self.wake.set()
        print(f"{self.me} election: {reason}", flush=True)

    def handle(self, msg, sock):
        s = self.server
        addr = endpoint(msg.get("node"))
        kind = msg["type"]
        term = msg.get("term")
        with s.lock:
            if (not self.enabled or s.closed or addr == self.me
                    or msg.get("recipient") != s.room_id or type(term) is not int
                    or not isinstance(msg.get("session"), str)):
                return
            # A promoted server initially has a singleton view. Peers whose
            # logs were collected can still ask it for a lost announcement.
            known = s.monitor.sessions.get(addr)
            if known is None and kind == "ELECTION":
                known = self.recovering.get(addr) or self.departed.get(addr)
            if known != msg["session"]:
                return
            if kind == "ELECTION":
                if priority(addr) >= priority(self.me):
                    return
                if not s.leader and not s.election_needed.is_set() and max(s.view, key=priority) == self.me:
                    reply = dict(type="COORDINATOR", term=self.term)
                else:
                    self.pause("Higher priority requested")
                    reply = dict(type="OK")
                records = []
            elif priority(addr) <= priority(self.me) or term < self.term:
                return
            elif kind == "RECOVER":
                self.pause("Synchronizing surviving logs")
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
                    if s.view[0] == max(s.view, key=priority):
                        continue
                    self.pause("Higher priority member synchronized")
                self.wake.clear()
                target, self.target = self.target, None
                roster = dict(s.monitor.sessions)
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
        higher = [a for a in roster if priority(a) > priority(self.me)]
        for addr in sorted(higher, key=priority, reverse=True):
            try:
                reply = self.call(addr, roster[addr], "ELECTION", term)
            except (OSError, EOFError):
                continue
            if reply.get("type") == "OK":
                return  # The worker retries if COORDINATOR never arrives.
            if reply.get("type") == "COORDINATOR":
                s.rejoin(addr, reply["term"])
                return
        with s.lock:
            if self.target or self.term != term or s.closed:
                return
            self.term += 1
            term = self.term
            batches = [snapshot(s.history)]
        survivors = {}
        for addr, sid in roster.items():
            if addr == self.me or addr in higher:
                continue
            try:
                records = self.call(addr, sid, "RECOVER", term)
            except (ConnectionRefusedError, socket.timeout):
                continue
            batches.append(records)
            survivors[addr] = sid
        merged = reconcile(batches)
        with s.lock:
            if s.closed or self.target or self.term != term:
                return
            self.departed.clear()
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
