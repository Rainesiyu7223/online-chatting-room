"""One chat room with a TCP sequencer and optional followers."""
import argparse
import discovery
import heartbeat
import election
import queue
import re
import socket
import socketserver
import sys
import threading
import time
import uuid

from history import History
from protocol import encode, receive, valid_text


def payload(msg, kind):
    mid, body = msg.get("message_id"), msg.get("content")
    if (msg.get("type") != kind or not isinstance(mid, str)
            or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", mid)
            or not valid_text(body, 2000)):
        raise ValueError(f"Invalid {kind}")
    if kind != "CHAT" and not valid_text(msg.get("username"), 32):
        raise ValueError("Invalid username")
    return mid, body


def disconnect(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


class ChatServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address, leader=None, web_port=None):
        self.lock = threading.Lock()
        self.send_lock = threading.Lock()
        self.clients = set()  # Includes downstream servers on the leader.
        self.room_id = uuid.uuid4().hex
        self.cluster_id = uuid.uuid4().hex
        self.web_port = web_port
        self.web_ports = [web_port]
        self.history = History()
        # Log length includes tentative records. Only this prefix is client-visible.
        self.committed = 0
        self.commit_target = 0
        self.stopped = threading.Event()
        self.leader = leader
        self.upstream = None
        self.closed = False
        super().__init__(address, ClientHandler)
        self.view = () if leader else (self.server_address,)
        self.monitor = heartbeat.Monitor(self.server_address, self.room_id)
        self.election_needed = threading.Event()
        self.failure = ""
        self.peers = {}
        self.bully = election.Bully(self)
        if not leader:
            self.monitor.update(self.view, [self.room_id])
        else:
            try:
                self.rejoin(leader, None)
            except BaseException:
                self.server_close()
                raise
        threading.Thread(target=self.retry_gaps, daemon=True).start()

    def rejoin(self, leader, term):
        link = socket.create_connection(leader, timeout=5)
        stream = link.makefile("rb")
        try:
            link.sendall(encode(dict(type="PEER", node=self.server_address, session=self.room_id, web_port=self.web_port)))
            welcome = receive(stream)
            cursor = welcome.get("last_seq")
            if (welcome.get("type") != "READY" or type(cursor) is not int or cursor < 0):
                raise ValueError("Invalid leader handshake")
            cluster = welcome.get("cluster", self.cluster_id)
            if (not isinstance(cluster, str) or len(cluster) != 32
                    or term is not None and cluster != self.cluster_id):
                raise ValueError("Wrong room")
            initial = discovery.members(welcome.get("view"))
            if self.server_address in initial:
                raise ValueError("Address already registered")
            log = History()
            for expected in range(1, cursor + 1):
                msg = receive(stream)
                payload(msg, "MESSAGE")
                if msg.get("seq") != expected:
                    raise ValueError("Incomplete initial replay")
                log.append(msg)
            # A recovering node cannot vote for a log missing committed data.
            with self.lock:
                if term is not None and (self.bully.term > term or welcome.get("term") != term
                                         or not self.election_needed.is_set()):
                    raise ValueError("Stale election")
                if log.entries[:self.committed] != self.history.entries[:self.committed]:
                    raise ValueError("Conflicting committed history")
                self.bully.hold_until = time.monotonic() + election.HOLD
            link.sendall(encode(dict(type="SYNCED", last_seq=cursor)))
            while True:
                msg = receive(stream)
                if msg.get("type") == "VIEW":
                    break
                payload(msg, "MESSAGE")
                log.append(msg)
            view = discovery.members(msg.get("view"))
            epoch = msg.get("term", 0)
            if (initial[0] != view[0] or self.server_address not in view or log.pending
                    or msg.get("last_seq") != len(log) or type(epoch) is not int):
                raise ValueError("Incomplete admission")
            # Acknowledge the part of the continuous replay not covered by SYNCED
            # before publishing the new socket to other writer threads.
            if len(log) > cursor:
                link.sendall(encode(dict(type="REPLICA_ACK", last_seq=len(log))))
            link.settimeout(None)
            with self.lock:
                if self.closed or (term is not None and (epoch != term or self.bully.term > epoch)):
                    raise ValueError("Stale coordinator")
                for old in self.history.entries[:self.committed]:
                    if old["seq"] > len(log) or log.entries[old["seq"] - 1] != old:
                        raise ValueError("Coordinator history conflicts with local history")
                committed = msg.get("committed")
                if type(committed) is not int or not self.committed <= committed <= len(log):
                    raise ValueError("Invalid admission commit index")
                self.bully.learn(msg, view, msg["sessions"])
                self.install(log, link, view, msg.get("sessions"), epoch, committed)
                self.cluster_id = cluster
                self.web_ports = msg.get("web_ports", [])
            threading.Thread(target=self.follow, args=(stream, link), daemon=True).start()
        except BaseException:
            stream.close()
            link.close()
            raise

    def install(self, log, link, view, sessions, term, committed):
        # The old reader must never deliver into a new term.
        monitor = heartbeat.Monitor(self.server_address, self.room_id)
        monitor.counter = self.monitor.counter
        monitor.update(view, sessions)
        previous = self.upstream
        self.upstream = link
        self.leader = view[0] if link else None
        self.monitor = monitor
        self.view = view
        self.web_ports = [self.web_port]
        self.bully.term = term
        self.bully.target = None
        self.failure = ""
        self.election_needed.clear()
        if previous:
            disconnect(previous)
            previous.close()
        self.peers.clear()
        # An existing client may already have the prefix but not the tentative tail.
        missed = log.entries[self.committed:committed]
        self.committed = self.commit_target = committed
        self.history = log
        for client in list(self.clients):
            if client.peer:
                self.clients.discard(client)
                disconnect(client.request)
            elif missed:
                try:
                    client.outbox.put_nowait(missed)
                except queue.Full:
                    disconnect(client.request)
        self.bully.check_view()

    def lost(self, reason, link):
        with self.lock:
            if self.closed or self.upstream is not link or self.election_needed.is_set():
                return
            if self.bully.enabled:
                self.bully.pause(reason)
                disconnect(link)
                return
        self.stop_links(reason)

    def check_timeouts(self):
        removed = []
        with self.lock:
            if self.closed or self.election_needed.is_set():
                return
            link = self.upstream
            expired = self.monitor.expired()
            if self.leader:
                if self.view[0] not in expired:
                    return
            else:
                for addr in expired:
                    peer = self.peers.pop(addr)
                    self.clients.discard(peer)
                    removed.append((addr, peer))
                if removed:
                    self.broadcast_view()
        if link:
            self.lost("Leader heartbeat timed out", link)
        for addr, peer in removed:
            print("Follower heartbeat timed out:", addr, flush=True)
            disconnect(peer.request)

    def stop_links(self, reason=""):
        with self.lock:
            if self.closed:
                return
            self.closed = True
            if reason:
                self.failure = reason
                print(reason, file=sys.stderr, flush=True)
                if self.leader:
                    self.election_needed.set()
            self.view = ()
            self.stopped.set()
            clients = list(self.clients)
            self.clients.clear()
        if self.upstream:
            disconnect(self.upstream)
            self.upstream.close()
        for client in clients:
            disconnect(client.request)

    def server_close(self):
        self.stop_links()
        super().server_close()

    def follow(self, stream, link):
        try:
            with stream:
                while True:
                    msg = receive(stream)
                    if msg.get("type") == "VIEW":
                        view = discovery.members(msg.get("view"))
                        with self.lock:
                            if self.upstream is not link or self.election_needed.is_set():
                                return
                            if view[0] != self.leader or self.server_address not in view:
                                raise ValueError("Invalid group view")
                            self.monitor.update(view, msg.get("sessions"))
                            self.bully.learn(msg, view, msg["sessions"])
                            self.apply_commit(msg["committed"])
                            self.view = view
                            self.web_ports = msg.get("web_ports", [])
                            self.bully.check_view()
                    elif msg.get("type") == "LEASE":
                        with self.lock:
                            if (self.upstream is not link or self.election_needed.is_set()
                                    or msg["term"] != self.bully.term):
                                return
                            self.bully.hold_until = time.monotonic() + election.HOLD
                        self.send_upstream(dict(msg, type="LEASED"), expected=link)
                    elif msg.get("type") == "COMMIT":
                        with self.lock:
                            if self.upstream is not link or self.election_needed.is_set():
                                return
                            self.apply_commit(msg["last_seq"])
                    else:
                        mid, body = payload(msg, "MESSAGE")
                        self.deliver(msg["username"], mid, body, seq=msg.get("seq"), link=link)
        except (OSError, EOFError, ValueError, KeyError):
            self.lost("Leader TCP link lost or invalid", link)

    def broadcast_view(self):
        # Called under the same lock as message sequencing and registration.
        for addr in self.peers:
            self.bully.recovering.pop(addr, None)
        self.view = (self.server_address, *sorted(self.peers))
        sessions = [self.room_id] + [self.peers[node].session for node in self.view[1:]]
        self.monitor.update(self.view, sessions)
        if (self.bully.enabled and len(self.bully.voters) > 1
                and self.bully.voters.keys().isdisjoint(self.peers)):
            self.bully.pause("No voting majority")
        self.bully.check_view()
        self.web_ports = [self.web_port] + [self.peers[node].web_port for node in self.view[1:]]
        frame = dict(type="VIEW", view=self.view, sessions=sessions, web_ports=self.web_ports,
                     voters=self.bully.roster_frame(),
                     term=self.bully.term, last_seq=len(self.history), committed=self.committed)
        for peer in self.peers.values():
            try:
                peer.outbox.put_nowait([frame])
            except queue.Full:
                disconnect(peer.request)

    def send_upstream(self, msg, expected=None):
        with self.lock:
            link = self.upstream
            if expected is not None and link is not expected:
                return
            if not link or self.closed or self.election_needed.is_set():
                raise OSError("Upstream unavailable")
        try:
            with self.send_lock:
                link.sendall(encode(msg))
        except OSError:
            self.lost("Leader TCP send failed", link)
            raise

    def request_gap(self):
        with self.lock:
            gap = self.history.gap()
            if self.closed or not self.leader or self.election_needed.is_set():
                return
            # A missing final frame leaves the hold-back buffer empty.
            leader_beat = self.monitor.last.get(self.view[0])
            if not gap and leader_beat and leader_beat[2] > len(self.history):
                gap = len(self.history) + 1, leader_beat[2]
        if gap:
            self.send_upstream(dict(type="NACK", first=gap[0], last=gap[1]))

    def retry_gaps(self):
        while not self.stopped.wait(1):
            try:
                self.request_gap()
                # Retry the final ACK if either direction missed a control frame.
                with self.lock:
                    link = self.upstream
                    end = len(self.history)
                    pending = link and self.commit_target < end
                if pending:
                    self.send_upstream(dict(type="REPLICA_ACK", last_seq=end, retry=True),
                                       expected=link)
            except OSError:
                continue

    def fanout(self, batch, peers):
        """Called under lock. A syncing peer needs records but not COMMIT before VIEW."""
        for client in tuple(self.clients):
            if client.peer != peers:
                continue
            if peers and batch[0]["type"] in ("COMMIT", "LEASE") and client not in self.peers.values():
                continue
            try:
                client.outbox.put_nowait(batch)
            except queue.Full:
                self.clients.discard(client)
                disconnect(client.request)

    def apply_commit(self, seq):
        """Under lock, never expose a hole, even when COMMIT overtakes NACK repair."""
        if type(seq) is not int or seq < 0:
            raise ValueError("Invalid commit index")
        self.commit_target = max(self.commit_target, seq)
        end = min(self.commit_target, len(self.history))
        if end <= self.committed:
            return
        batch = self.history.entries[self.committed:end]
        self.committed = end
        self.fanout(batch, peers=False)
        if not self.leader:
            self.fanout([dict(type="COMMIT", last_seq=end)], peers=True)

    def acknowledge(self, node, peer, seq, retry=False):
        with self.lock:
            if (not self.bully.writable() or self.leader
                    or self.peers.get(node) is not peer or peer not in self.clients):
                return
            if type(seq) is not int or not 0 <= seq <= len(self.history):
                raise ValueError("Invalid replica acknowledgement")
            if node not in self.bully.voters and seq > self.committed:
                return
            if retry and seq <= self.committed:
                peer.outbox.put_nowait([dict(type="COMMIT", last_seq=self.committed)])
            else:
                self.apply_commit(seq)

    def publish(self, name, msg):
        mid, body = payload(msg, "CHAT")
        if self.leader:
            self.send_upstream(dict(type="FORWARD", username=name, message_id=mid, content=body))
        else:
            self.deliver(name, mid, body)

    def deliver(self, name, mid, body, seq=None, peer=None, link=None):
        ack = None
        with self.lock:
            if not self.bully.writable():
                raise OSError("Service paused")
            if link is not None and self.upstream is not link:
                return
            if self.leader and seq is None:
                raise OSError("Sequencer changed")
            if peer is not None and peer not in self.clients:
                raise OSError("Peer removed")
            if not self.leader:
                if mid in self.history.ids:
                    return
                seq = len(self.history) + 1
            previous = self.history.gap()
            released = self.history.append(dict(type="MESSAGE", message_id=mid, content=body,
                                                username=name, seq=seq))
            gap = self.history.gap()
            if self.leader:
                if released:
                    self.apply_commit(self.commit_target)
                    ack = len(self.history)
            elif released:
                self.fanout(released, peers=True)
                # Losing a replica cannot confirm an outstanding write. Also
                # wait for survivors to rejoin after an election.
                if (len(self.bully.voters) == 1 and not self.peers and not self.bully.recovering
                        and self.committed == seq - 1):
                    self.apply_commit(seq)
        if ack is not None:
            self.send_upstream(dict(type="REPLICA_ACK", last_seq=ack), expected=link)
        if gap and gap != previous:
            self.request_gap()


class ClientHandler(socketserver.StreamRequestHandler):
    def write_loop(self):
        try:
            while True:
                frame = self.outbox.get()
                if frame is None:
                    return
                for message in frame:
                    self.request.sendall(encode(message))
        except OSError:
            disconnect(self.request)

    def handle(self):
        self.outbox = queue.Queue(maxsize=256)
        node = None
        try:
            join = receive(self.rfile)
            if join.get("type") in election.CONTROL:
                self.server.bully.handle(join, self.request)
                return
            self.peer = join.get("type") == "PEER"
            if self.peer:
                if self.server.leader:
                    return
                node = discovery.endpoint(join.get("node"))
                self.web_port = join.get("web_port")
                if self.web_port is not None and (type(self.web_port) is not int or not 1 <= self.web_port <= 65535):
                    return
                self.session = join.get("session")
                if not isinstance(self.session, str) or len(self.session) != 32:
                    return
            elif join.get("type") == "JOIN" and valid_text(join.get("username"), 32):
                self.name = join["username"].strip()
            else:
                return
            # Register at exactly the cursor advertised in the first frame.
            with self.server.lock:
                if self.server.closed or self.server.election_needed.is_set() or (self.peer and self.server.leader):
                    return
                if not self.peer and not self.server.bully.writable():
                    return
                kind = "READY" if self.peer else "WELCOME"
                history = self.server.history
                cursor = len(history) if self.peer else self.server.committed
                welcome = dict(type=kind, last_seq=cursor)
                after = cursor
                if self.peer:
                    if node in self.server.view or len(self.server.view) >= 64:
                        return
                    deadline = time.monotonic() + election.LEASE
                    if self.server.bully.recovering and node not in self.server.bully.voters:
                        return
                    welcome.update(view=self.server.view, cluster=self.server.cluster_id,
                                   term=self.server.bully.term)
                    after = 0
                elif join.get("resume") is True:
                    if "after" in join:
                        after = join["after"]
                        if (join.get("cluster") != self.server.cluster_id or type(after) is not int
                                or not 0 <= after <= cursor or
                                (after and history.entries[after-1]["message_id"] != join.get("anchor"))):
                            return
                    welcome.update(cluster=self.server.cluster_id, view=self.server.view,
                                   anchor=history.entries[cursor-1]["message_id"] if cursor else None)
                self.outbox.put_nowait([welcome])
                if after < cursor:
                    self.outbox.put_nowait(history.replay(after + 1, cursor))
                self.server.clients.add(self)
            threading.Thread(target=self.write_loop, daemon=True).start()
            if self.peer:
                ack = receive(self.rfile)
                if (ack.get("type") != "SYNCED" or type(ack.get("last_seq")) is not int
                        or ack["last_seq"] != cursor):
                    return
                with self.server.lock:
                    if (self.server.election_needed.is_set() or self not in self.server.clients or node in self.server.view
                            or self.session in self.server.monitor.sessions.values()
                            or len(self.server.view) >= 64
                            or time.monotonic() >= deadline):
                        return
                    # SYNCED proves the initial replay. Advance before admission
                    # so this peer learns the boundary in VIEW, never a stray COMMIT.
                    voters = self.server.bully.voters
                    if node in voters or len(voters) < 3:
                        voters[node] = self.session
                        self.server.apply_commit(cursor)
                    self.deadline = deadline
                    self.server.peers[node] = self
                    self.server.broadcast_view()
            while True:
                msg = receive(self.rfile)
                if not self.peer and msg.get("type") == "PING":
                    with self.server.lock:
                        if not self.server.bully.writable():
                            return
                        self.outbox.put_nowait([dict(type="PONG", view=self.server.view)])
                elif self.peer and msg.get("type") == "LEASED":
                    with self.server.lock:
                        if (self.server.peers.get(node) is self
                                and msg.get("term") == self.server.bully.term
                                and not self.server.election_needed.is_set()
                                and type(msg.get("sent")) in (float, int)
                                and msg["sent"] <= time.monotonic()):
                            self.deadline = max(self.deadline, msg["sent"] + election.LEASE)
                elif self.peer and msg.get("type") == "REPLICA_ACK":
                    self.server.acknowledge(node, self, msg.get("last_seq"),
                                            retry=msg.get("retry") is True)
                elif self.peer and msg.get("type") == "NACK":
                    with self.server.lock:
                        batch = self.server.history.replay(msg.get("first"), msg.get("last"))
                    self.outbox.put_nowait(batch)
                elif self.peer:
                    mid, body = payload(msg, "FORWARD")
                    self.server.deliver(msg["username"].strip(), mid, body, peer=self)
                else:
                    self.server.publish(self.name, msg)
        except (EOFError, OSError, ValueError, queue.Full):
            pass
        finally:
            with self.server.lock:
                self.server.clients.discard(self)
                if self.server.peers.get(node) is self:
                    del self.server.peers[node]
                    if not self.server.closed and not self.server.election_needed.is_set():
                        self.server.broadcast_view()
            disconnect(self.request)
            try:
                self.outbox.put_nowait(None)
            except queue.Full:
                pass  # The writer exits on the closed socket.


def endpoint(value):
    host, _, port = value.rpartition(":")
    if not host or not port.isdecimal() or not 1 <= int(port) <= 65535:
        raise argparse.ArgumentTypeError("Expected HOST:PORT")
    return host, int(port)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5002)
    parser.add_argument("--leader", type=endpoint, help="Follow HOST:PORT")
    parser.add_argument("--web-port", type=int, help="Enable local web chat on this port")
    discovery.options(parser)
    parser.add_argument("--bootstrap", action="store_true", help="Start a discoverable leader")
    args = parser.parse_args()
    if args.web_port is not None and not 1 <= args.web_port <= 65535:
        parser.error("Invalid web port")
    if sum(map(bool, (args.bootstrap, args.discover, args.leader))) > 1:
        parser.error("Choose only one of --bootstrap, --discover and --leader")
    if not 1 <= args.discovery_port <= 65535:
        parser.error("Invalid discovery port")
    try:
        address = (socket.gethostbyname(args.host), args.port)
        dynamic = args.bootstrap or args.discover
        if dynamic and args.port == args.discovery_port:
            parser.error("Choose different UDP ports for discovery and heartbeats")
        if dynamic:
            discovery.endpoint(address)
            if args.lan == address[0].startswith("127."):
                parser.error("Use --lan with a concrete LAN --host, or loopback without --lan")
        def start(leader):
            return ChatServer(address, leader, args.web_port)
        with (discovery.connect(args, start, address) if args.discover else start(args.leader)) as server:
            server.bully.start()
            heartbeat.start(server)
            if dynamic:
                discovery.respond(server, args.discovery_port)
                print("Discovery UDP", args.discovery_port, "Group View", server.view, flush=True)
            role = f"Follower of {server.leader}" if server.leader else "Leader"
            print(role, "listening on", server.server_address, flush=True)
            if args.web_port is None:
                server.serve_forever()
            else:
                from web_chat import WebServer
                with WebServer(("127.0.0.1", args.web_port), server) as web:
                    print(f"Web chat http://127.0.0.1:{web.server_port}", flush=True)
                    threading.Thread(target=web.serve_forever, daemon=True).start()
                    try:
                        server.serve_forever()
                    finally:
                        web.shutdown()
    except KeyboardInterrupt:
        pass
    except (OSError, EOFError, ValueError) as exc:
        parser.exit(1, f"Server error: {exc or 'connection closed during handshake'}\n")
