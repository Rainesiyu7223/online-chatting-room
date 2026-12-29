"""IPv4 discovery. A single offer includes the whole active TCP view."""
import ipaddress
import json
import socket
import threading
import time
import uuid

from protocol import encode

PORT = 5050
LOCAL = "127.0.0.1"
TAG = "orbit-32-v1"


def endpoint(value):
    if not isinstance(value, (list, tuple)) or len(value) != 2:
        raise ValueError("Expected IP and port")
    host, port = value
    if not isinstance(host, str) or type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("Invalid address")
    ip = ipaddress.IPv4Address(host)
    if ip.is_unspecified or ip.is_multicast or host == "255.255.255.255":
        raise ValueError("Advertise a concrete interface IP")
    return str(ip), port


def members(value):
    if not isinstance(value, list) or not 1 <= len(value) <= 64:
        raise ValueError("Invalid group size")
    result = tuple(endpoint(item) for item in value)
    if len(set(result)) != len(result):
        raise ValueError("Duplicate member")
    return result


def packet(data, kind):
    msg = json.loads(data.decode())
    if not isinstance(msg, dict) or msg.get("app") != TAG or msg.get("type") != kind:
        raise ValueError("Unknown discovery packet")
    if not isinstance(msg.get("id"), str) or len(msg["id"]) != 32:
        raise ValueError("Invalid discovery ID")
    return msg


def offer(chat, data, source):
    request = packet(data, "DISCOVER")
    if request.get("node") is not None:
        endpoint(request["node"])
    with chat.lock:
        if chat.closed or chat.election_needed.is_set() or not chat.view:
            return
        local = ipaddress.IPv4Address(chat.server_address[0]).is_loopback
        if local != ipaddress.IPv4Address(source[0]).is_loopback:
            return
        return encode(dict(app=TAG, type="OFFER", id=request["id"], view=chat.view))


def respond(chat, port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        sock.bind(("", port))
        sock.settimeout(0.25)
    except BaseException:
        sock.close()
        raise

    def serve():
        with sock:
            while not chat.stopped.is_set():
                try:
                    data, source = sock.recvfrom(4096)
                    reply = offer(chat, data, source)
                    if reply:
                        sock.sendto(reply, source)
                except (ValueError, RecursionError, OSError):
                    continue

    bound_port = sock.getsockname()[1]
    threading.Thread(target=serve, daemon=True).start()
    return bound_port


def discover(port, lan=False, node=None, timeout=0.5):
    """One bounded round. Local unicast also works on Macs sharing a UDP port."""
    nonce = uuid.uuid4().hex
    request = encode(dict(app=TAG, type="DISCOVER", id=nonce, node=node))
    result = set()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        if node:
            sock.bind((node[0], 0))
        if lan and node:
            # Some interfaces do not deliver outgoing broadcasts back to this host.
            sock.sendto(request, (node[0], port))
        sock.sendto(request, ("255.255.255.255" if lan else LOCAL, port))
        deadline = time.monotonic() + timeout
        while (remaining := deadline - time.monotonic()) > 0:
            sock.settimeout(remaining)
            try:
                data, source = sock.recvfrom(4096)
                msg = packet(data, "OFFER")
                if msg["id"] != nonce or source[1] != port:
                    continue
                view = members(msg.get("view"))
                if any(ipaddress.IPv4Address(ip).is_loopback == lan for ip, _ in view):
                    continue
                result.update(view if node is None else view[:1])
            except socket.timeout:
                break
            except (ValueError, RecursionError, ConnectionResetError):
                # Windows can report ICMP port-unreachable for the local probe.
                continue
    return sorted(result)


def connect(args, opener, node=None):
    """Retry discovery and the complete TCP handshake, not just connect()."""
    last = "no UDP reply"
    for _ in range(5):
        targets = discover(args.discovery_port, args.lan, node)
        if node and len(targets) > 1:
            raise OSError("Multiple leaders discovered. Specify --leader explicitly.")
        for target in targets:
            if target == node:
                continue
            try:
                return opener(target)
            except (OSError, EOFError, ValueError) as exc:
                last = f"{target}: {exc or 'closed connection'}"
    raise OSError(f"Discovery failed ({last}). Check --bootstrap, --lan and --discovery-port.")


def options(parser):
    parser.add_argument("--discover", action="store_true", help="Find an existing cluster")
    parser.add_argument("--lan", action="store_true", help="Use IPv4 broadcast instead of loopback")
    parser.add_argument("--discovery-port", type=int, default=PORT)
