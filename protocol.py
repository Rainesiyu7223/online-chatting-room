"""Shared JSON line framing for the chat protocol."""
import json

LIMIT = 16384


def encode(message):
    data = (json.dumps(message, ensure_ascii=False) + "\n").encode("utf-8")
    if len(data) > LIMIT:
        raise ValueError("Frame too large")
    return data


def receive(stream):
    data = stream.readline(LIMIT + 1)
    if not data:
        raise EOFError
    if len(data) > LIMIT or not data.endswith(b"\n"):
        raise ValueError("Invalid frame")
    try:
        message = json.loads(data.decode("utf-8"))
    except RecursionError as exc:
        raise ValueError("Excessive nesting") from exc
    if not isinstance(message, dict):
        raise ValueError("Expected object")
    return message


def valid_text(value, limit):
    return (isinstance(value, str) and 0 < len(value) <= limit
            and value.isprintable() and bool(value.strip()))
