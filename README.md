# Online Chatting Room — Group 32

## Partition behavior

Use **three servers** to keep chatting through a single node outage. All
servers must run this version. The bootstrap process is a standalone room
until a second server finishes replay. The first three admitted addresses
(including bootstrap) become voters. Later servers can replicate and serve
clients but cannot authorize writes or win elections. The address roster is
separate from Group View and does not shrink on disconnect.

| Voters admitted | Votes required | During a partition |
| --- | --- | --- |
| 1 | 1 | Local demo only, no redundancy |
| 2 | 2 | Both sides stop writing on a 1+1 split |
| 3 | 2 | Only the pair can commit on a 2+1 split. Three singletons stop. |

A disconnected node may take time to detect the fault. Clients keep pending
messages until a committed echo. The web API reports Paused while the local
server lacks authority. Reconnect the original live nodes to resume after a
partition. Avoid restarting a minority as a new bootstrap room.

For a reproducible check run `python3 -m unittest -v test_partition`. It
cuts replication sockets and blocks election and lookup traffic between
live in-process servers. It checks the losing side's tentative tail, replay
after healing, lost lease replies, observers and incomplete admissions.

## Quick start on two computers

Use the same project files and Python 3.10+ on both machines. Stop any
previous local demos first. Use a trusted IPv4 network that permits
broadcast and peer-to-peer traffic. No external Python packages are needed.

1. On computer A run `python3 run_cluster.py --lan a` and wait for
   **Cluster ready**. It starts TCP 5002 and 5003 and opens
   http://127.0.0.1:8080. The second web interface is on 8081.
2. On computer B run `python3 run_cluster.py --lan b`. It discovers the
   room, starts TCP 5004 and opens http://127.0.0.1:8082. On Windows,
   substitute `py -3` for `python3` if needed.
3. Enter `status` on each computer. Both should list three nodes, with
   the same Leader. The highest numeric IPv4 address wins, with TCP port
   breaking ties. A and B label machines, not fixed election roles.

Each launcher manages only its own processes. Try `crash 5004` then
`start 5004` on B while A remains online. With B's only process down,
its open tab must wait for that process to return. Restart B with the
original command if you quit its launcher. A hosts two voters. If A is disconnected, B alone cannot write.
Restore connectivity while the processes are running. If both voters on A
have crashed, restart the demo as a new room. In-memory votes and history
do not survive a full shutdown.

The launcher prints the selected LAN IP. If it picked a VPN or another
adapter, append `--host 192.168.1.10` using this computer's own LAN IP.
Append `--no-browser` to open tabs manually. Web listeners stay on
loopback. UDP 5050 is used for discovery. Each server needs its numbered
port available for both TCP messaging and UDP heartbeats.

## Start three local servers and the browser UI

```sh
python3 run_cluster.py
```

Wait for **Cluster ready**, then open http://127.0.0.1:8080,
http://127.0.0.1:8081 and http://127.0.0.1:8082. Keep the terminal
open. Ctrl+C stops the processes started by this command. Stop any
previous demo servers first. This launcher checks TCP 5002–5004 and
8080–8082 plus UDP 5002–5004 and 5050 before starting. Individual
processes that exit after startup stay down for failover demos.

### Simulate a crash in the same terminal

At the `cluster>` prompt, type `status` to see the current roles. Use the
TCP port, not the web port or PID. For example, enter `crash 5004` to kill
only that child process. Wait for the election, then enter `status` again.
Use `start 5004` to rejoin by discovery. The last running node is protected
because history is held in memory. Use `quit` or Ctrl+C to end the demo.

## Single-server terminal demo

One TCP leader supports terminal clients and optional followers. Python 3.10+,
standard library only. Run these commands from the repository root in
three separate terminals.

```sh
python3 run_server.py
python3 run_client.py --name Alice
python3 run_client.py --name Bob
```

Type a message and press Enter. Both terminals should show the same
numbered line, including the sender. Use /quit to leave and Ctrl+C to
stop the server. Run `python3 -m unittest discover -v` for tests.

The default endpoint is 127.0.0.1:5002. Both commands accept --host
and --port. Use only on a trusted network. There is no authentication
or encryption. State is in memory and resets on restart.

## Phase 8 · Acceptance and demo

Run from the repository root with Python 3.10 or later. No third-party
Python packages are required. The Node tests are optional for development.

| Command | What it checks |
| --- | --- |
| `python3 acceptance.py` | Starts and stops an isolated three-process room on temporary loopback ports. Requires TCP and UDP binding. |
| `python3 acceptance_pause.py` | POSIX only. Pauses the original leader with SIGSTOP, verifies majority progress and resumes it with SIGCONT to compare all three logs. |
| `python3 acceptance.py --offline` | Runs the same chat and recovery scenario with socket pairs and an in-process registry. No UDP discovery, heartbeat timers or OS process crashes. |
| `python3 -m unittest discover -v` | Full Python suite including real loopback discovery, heartbeat and election tests. |
| `node --test test_web.cjs` | Simulates browser requests and lost responses, including delivery before a failed response. |

The isolated run uses three concurrent clients sending 40 messages each.
It compares their live order and all replicas, resends duplicate IDs, stops
a Follower, resumes from sequence 120, and restarts the Follower. It then
stops the current Leader, sends through an existing connection, and restarts
the former Leader. Success requires three identical 122-message histories
including the original prefix. A failed check exits nonzero. The takeover
time includes polling and excludes manual restart. The tool only stops
processes that it started. It never uses the demo room to inject faults.

### Architecture

Example after all three demo nodes have synchronized. Roles can change.
Discovery and heartbeats use UDP. The elected Leader accepts forwarded
messages over TCP and distributes the same numbered stream to all peers.

```mermaid
flowchart TD
    Web["Browser tab"] -->|"HTTP on loopback"| API["Local web interface"]
    API -->|"Publish and poll"| A["Follower 5002"]
    CLI["Terminal client"] -->|"TCP JOIN and resume"| B["Follower 5003"]
    CLI -.->|"UDP discovery 5050"| A
    A <-->|"TCP relay, replay and NACK"| L["Leader 5004"]
    B <-->|"TCP relay, replay and NACK"| L
    A <-.->|"UDP heartbeat"| B
    A <-.->|"UDP heartbeat"| L
    B <-.->|"UDP heartbeat"| L
```

All admitted nodes can respond to discovery. Election probes, recovery
requests and coordinator announcements use the chat TCP listeners. The web
interface runs in its server process. A loaded tab can switch to another
advertised local interface if that process exits.

### Check a running room without sending messages

Wait for the Group View to settle and pause sending. List **all current
TCP addresses**, excluding stopped servers. For the one-Mac demo run

```sh
python3 acceptance.py --verify 127.0.0.1:5002 127.0.0.1:5003 127.0.0.1:5004
```

This joins briefly as Verifier, checks the elected Leader and shared
room ID, then reads each full log over TCP. It compares contiguous sequence
numbers, unique IDs, names and contents without printing chat text.
A difference reports the first mismatching sequence. Empty histories alone
do not demonstrate delivery. Run after sending messages. Verification is a
series of reads, so concurrent writes may produce a transient difference.

### Two-machine LAN demonstration with manual server commands

On a trusted IPv4 subnet, replace the example IPs with the actual LAN
addresses. The example uses two server processes on Mac A and one on Mac B.
Use one terminal per command. Wait for admission before starting the next.

```sh
# Mac A
python3 run_server.py --bootstrap --lan --host 192.168.1.10 --port 5002
python3 run_server.py --discover --lan --host 192.168.1.10 --port 5003
# Mac B
python3 run_server.py --discover --lan --host 192.168.1.20 --port 5004
# One terminal client on each machine
python3 run_client.py --discover --lan --name Alice
python3 run_client.py --discover --lan --name Bob
```

1. Send concurrently from both machines. Pause and run the check below.
2. With the example addresses, stop 5004 with Ctrl+C. Check that the
   surviving nodes agree on 5003. Send again, then verify only the two
   active addresses. An explicit client connection to 5004 before the
   fault can demonstrate reconnection if discovery picked another server.
3. Restart 5004 using its --discover command. Wait for replay and election.
   Repeat the three-node check. Record the Leader, message count and
   any missing or repeated IDs at each step. LAN discovery depends on the
   subnet allowing broadcast and the hosts allowing inbound TCP and UDP.

```sh
python3 acceptance.py --verify 192.168.1.10:5002 192.168.1.10:5003 192.168.1.20:5004
```

## Phase 4 · UDP discovery and Group View

Restart all processes on this version. Use one terminal per command.
Start one bootstrap node. Other servers join the current Leader. For a
step-by-step demo, wait for the view to settle after each start. The
highest eligible voter by numeric IP and port wins after synchronization.

```sh
python3 run_server.py --bootstrap --port 5002 --web-port 8080
python3 run_server.py --discover --port 5003 --web-port 8081
python3 run_server.py --discover --port 5004 --web-port 8082
python3 run_client.py --discover --name Alice
```

Open http://127.0.0.1:8080 and click **Group View**. Check that the same
three addresses appear on 8081 and 8082. Stop the 5004 process and check
that both remaining pages drop to two members. Restart 5004 to rejoin.
Pages remember local HTTP alternatives. The terminal client retries its
known TCP endpoints and repeats discovery when started with --discover.

- Local mode sends a UDP request to 127.0.0.1 on port 5050. Servers share
  that port. Any active server can return the full view in one OFFER.
- For a trusted IPv4 LAN, add `--lan --host <this-machine-LAN-IP>` to
  each server and `--lan` to the discovering terminal client. This sends
  DISCOVER to 255.255.255.255. Use concrete IPs on the same subnet.
  If broadcast is blocked, use the manual commands below.
- Use the same `--discovery-port` on all processes. Use a separate port
  for each independent room. A joining server never promotes itself on
  timeout. Start one bootstrap node explicitly, then retry failed joins.
- Run `python3 -m unittest -v test_cluster.ClusterTests.test_loopback_discovery_and_shared_port`
  to exercise real local UDP sockets and TCP on temporary ports.

### Membership protocol

DISCOVER carries a request ID and, for joining servers, their listening
address. OFFER echoes the ID and lists the Leader first. A server opens
TCP to that Leader and sends PEER with its address. READY includes the
current view and replay cursor. The new server replies SYNCED after replay.
The Leader queues a VIEW snapshot behind any intervening live messages.
The joining process checks the cursor before serving clients or answering
discovery. The Leader serializes VIEW updates with chat delivery and removes
members on TCP disconnect. Views support up to 64 nodes.

## Phase 5 · Heartbeats and failure detection

Restart every server with the Phase 4 commands above. Both manual and
discovery modes start the heartbeat worker automatically. Each server
uses its own TCP port number for UDP unicast (5002, 5003, 5004 in the
example). Keep discovery on a separate port (5050). On a LAN, allow
both protocols between nodes and use concrete interface addresses.

Every second each member sends its last contiguous sequence number,
process session ID and increasing heartbeat counter to the other members.
Open **Group View** to see the last heartbeat age and sequence at this
node. A local node shows "local". Duplicate packets and old sessions
do not extend the timeout. A sequence number advertises observed history,
not a durable commit.

- After five seconds without a valid heartbeat, the next check suspects a
  failure. Blocking UDP or suspending a laptop can also cause this.
- The Leader removes a timed-out Follower, closes its link and pushes
  the new view. A Follower only acts on Leader loss. It stops accepting
  chat during election and signals the Bully worker.
  Closing TCP can trigger failure handling immediately.
- Restart a removed process with --discover to recover from active peers.
  Connected clients attempt to switch automatically as described in Phase 7.

### Verification

Run `python3 -m unittest -v test_phase5` for controlled packet loss,
timeouts, stale sessions, tail repair and worker tests. Run
`python3 -m unittest -v test_cluster.ClusterTests.test_udp_heartbeat_loopback`
for actual IPv4 UDP exchange on temporary ports.

For a manual silent failure on macOS, in the **5003 Follower** terminal
press Ctrl+Z to suspend its foreground job. Leave the other terminals
running. After about 5–6 seconds, check the Leader terminal for
"Follower heartbeat timed out" and confirm 5002 and 5004 can still chat.
Run `fg` in the same terminal, stop the old Follower with Ctrl+C, and
restart it with the original --discover command. Check that the view
returns to three members and the new Follower has caught up.

## Phase 6 · Bully election and recovery

The command-line servers enable Bully automatically. Use the three Phase 4
commands on the same Mac, then open 8080 and 8081. The Group View lists
the current Leader first. Term is the election round, separate from the
message sequence. Each new server must finish replay before competing.

1. With 5002, 5003 and 5004 running, verify 5004 leads. Send a message
   and check that both surviving pages show its sequence number.
2. Stop 5004 with Ctrl+C. Keep the two other processes running. During
   election the UI may briefly show Electing. Wait for 5003 to lead.
3. Send from 8080 and verify that 8081 shows the same next sequence.
4. Restart 5004 with its original --discover command. It should recover
   the history and then take over. Use --bootstrap only for a new room.

Nodes probe higher priorities over TCP with ELECTION and wait for OK or
COORDINATOR. A timeout restarts the election. The winner requests logs
with RECOVER. Participants pause numbering. Recovery merges contiguous
and buffered messages, checks conflicts and rebuilds ID deduplication
before the winner announces COORDINATOR. Followers reconnect and replay.
Existing client connections on surviving nodes can continue after recovery.
An open tab on a stopped process can use a previously advertised local HTTP port.

### Majority authorization and healing

Bully still orders candidates by IP and port. A candidate needs recovery
responses from a majority including itself. Even then it cannot serve
writes until a voting follower has synchronized. That follower grants
a lease on the current upstream TCP session. The leader requests renewal
every 250 ms. Its one-second deadline runs from request send time, never
from reply arrival. A grantor waits 1.4 seconds from receipt before helping
another candidate. Each write and replica acknowledgement checks authority
under the server lock. A lease does not replace per-message replication.

A paused node probes the retained voter addresses for an active coordinator
in the same room. It validates the committed prefix before synchronization
and may replace a divergent tentative suffix. The original sender can
retry by ID. Conflicting committed records or an irreconcilable election
snapshot block recovery. Higher-priority nodes can compete again after sync.

Scope is a trusted LAN, bounded monotonic clock drift, unique endpoint
ownership and a stable, synchronized voter roster during a partition.
This is an in-memory demo. It does not provide durable voting, safe
concurrent voter replacement, protection against long system suspension,
or automatic recovery after a majority loses its state. Keep addresses
stable and restart a failed voter only against a live majority.

Run `python3 -m unittest -v test_phase6` for socket-pair fault tests and
`python3 -m unittest -v test_cluster.ClusterTests.test_loopback_bully_takeover`
for the IPv4 integration test.

## Phase 7 · Client reconnection

Restart the servers with the three Phase 4 commands. Reload any old tabs
once to get the new script. Wait until Group View contains all three
members before testing.

1. Open Alice on http://127.0.0.1:8080 and Bob on http://127.0.0.1:8081.
   Send a few messages. Leave some unsent text in Alice's input.
2. Stop Alice's server (5002) with Ctrl+C. Keep the tab open. Send from
   Bob. Alice's sidebar should switch from TCP 5002 to another active port.
   Check the nickname, draft and sequence numbers, then reply from Alice.
3. Restart 5002 using `python3 run_server.py --discover --port 5002 --web-port 8080`.
   Use --bootstrap only once when creating a room.
4. To test a Leader crash, open http://127.0.0.1:8082, wait for the full
   view, then stop 5004. The open page should reconnect after the election.
5. For a terminal test, start `python3 run_client.py --name Carol --port 5002`.
   Wait for Connected, stop 5002 and check that Carol resumes on a peer.
   Type during the outage to queue a message, or /quit to end the session.

An open tab keeps the original URL and uses its cached local Web ports for
HTTP requests. Only same-machine Web servers are eligible. Cross-port
requests require a loopback origin and the matching X-Orbit-Room header.
A refresh still needs a live server at the address in the URL. The terminal
uses its cached Group View plus UDP discovery in --discover mode. PING and
PONG update the view and detect stalled connections.

The room ID survives elections. Terminal JOIN with resume=true requests
extended WELCOME metadata. A returning client includes cluster, after
(last displayed sequence) and anchor (its message ID). The server queues
the missing range before live frames. Both interfaces wait for a matching
sequenced echo before discarding a pending ID. They retry unconfirmed
sends using the original ID. If no server has the matching room and history,
reconnection waits rather than combining incompatible histories. State is
in memory only. Closing the tab or quitting the terminal ends the session.

Run `python3 -m unittest -v test_phase7` for stream and HTTP tests.
Optional `node --test test_web.cjs` exercises the browser script with
simulated network failures and page elements.

## Browser chat

Start a fresh server with the optional web interface:

```sh
python3 run_server.py --port 5002 --web-port 8080
```

Open http://127.0.0.1:8080 in two tabs, choose different names and send
messages. You can also run `python3 run_client.py --name Bob` in a separate
terminal. To test the same room through another server, keep the first
process running and start this in another terminal:

```sh
python3 run_server.py --port 5003 --leader 127.0.0.1:5002 --web-port 8081
```

Visit http://127.0.0.1:8081 and check the same message numbers. Run the
same code version on all nodes. No npm dependencies or build step required.
The HTTP listener binds only to loopback, even with a LAN TCP address.
The browser reads in-memory history in pages of 100 and polls every 650 ms.
A display name is not authentication. Anyone with local access can read
the room. HTTP 202 means submitted, not durably stored.

## Multiple servers on one Mac

For manual addressing, wait for 5003 to take over before starting 5004.

```sh
python3 run_server.py --port 5002
python3 run_server.py --port 5003 --leader 127.0.0.1:5002
python3 run_server.py --port 5004 --leader 127.0.0.1:5003
python3 run_client.py --name Alice --port 5003
python3 run_client.py --name Bob --port 5004
```

Send from both terminals. Check that both see the same numbered lines once.
A client on 5002 can participate too. Omitting both --leader and --discover starts an independent
room. For a trusted LAN use --host with each machine's LAN address and
replace 127.0.0.1 with the leader's reachable IP in --leader.

Each follower opens one persistent duplex TCP connection to the leader
on the same port as clients. PEER begins synchronization. READY contains
last_seq, followed by that many historical MESSAGE frames, then live
traffic. The follower finishes initial replay before accepting clients. A follower
sends FORWARD with username, message_id and content. The leader filters
duplicate IDs, assigns seq, and sends MESSAGE to the replication streams.
All servers in a room must run this protocol version.

### Replication and client confirmation

A follower sends a cumulative REPLICA_ACK for its contiguous in-memory log.
In this three-voter design, one admitted voting follower's ACK is sufficient. The leader
advances its committed index and sends COMMIT to followers. SYNCED also
acknowledges the replayed prefix. A follower never exposes a gap, even if a
COMMIT arrives before a missing message. While waiting it retries the last
ACK every second, so an idle room can recover lost control frames.

Terminal echoes, WELCOME cursors, replay, and HTTP history all use the
committed prefix. HTTP 202 only means accepted for processing. If the leader
fails before replication, the live client retries its pending ID from its
last confirmed position. A surviving copy is reconciled during election and
deduplicated on retry. With other survivors, the winner waits for replay
confirmation before publishing its newly recovered tail.

Once replicated, the room cannot fall back to standalone writes. A lost
majority pauses service even when no messages are pending. Keep the sender
open until echo. There is no disk persistence.

Run `python3 -m unittest -v test_phase7` for pre/post-replication crashes,
lost ACK and COMMIT, rejoin and visibility tests.


There is no peer authentication. Anyone with access can claim to be a peer.

On a sequence gap, followers hold later frames and send a NACK with
inclusive first and last sequence numbers. Missing ranges are requested
again every second until filled. Duplicate frames are ignored. Missing
tail messages are detected from the Leader heartbeat. Run
`python3 -m unittest -v test_phase3` for tests using socket pairs.

Run `python3 -m unittest -v test_cluster` for local network tests.
The basic server class supports fixed-role tests until its Bully worker
starts. The command-line entry point starts that worker on every node.

## TCP protocol v1

One UTF-8 JSON object per line, terminated by LF, at most 16384 bytes
including LF. Read a full line before decoding. A TCP read can contain
part of a frame or several frames. Each client connection starts with JOIN.

| Direction | Example |
| --- | --- |
| Client to server | `{"type":"JOIN","username":"Alice"}` |
| Server to client | `{"type":"WELCOME","last_seq":0}` |
| Client to server | `{"type":"CHAT","message_id":"a1","content":"Hi"}` |
| Server to all joined clients | `{"type":"MESSAGE","message_id":"a1","username":"Alice","content":"Hi","seq":1}` |

Names are trimmed, printable and 1–32 characters. Chat text is printable,
nonblank and at most 2000 characters. Use a fresh UUID per send.
IDs allow 1–64 ASCII letters, digits, underscores or hyphens.
Malformed frames or invalid requests close the connection.
The server takes the sender name from JOIN. Names need not be unique.
The server ignores repeated IDs during its lifetime. MESSAGE is the
sender's echo. Initial terminal joins start at the current cursor.
Resumed joins replay missed entries. Slow clients with full outgoing
queues are disconnected. The demo retains IDs in memory for the session.

## Next integration steps (proposed, not implemented)

- Ordering — persist votes and support safe voter replacement.
- Client — consider persisting pending sends across process restarts.
