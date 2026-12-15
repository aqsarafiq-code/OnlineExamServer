"""Application protocol, length-prefixed TCP framing, and socket tuning helpers."""

import asyncio
import json
import socket
import struct
import sys
from typing import Any, Dict, Optional

HEADER_FORMAT = "!I"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

VALID_MESSAGE_TYPES = {
    "LOGIN",
    "GET_PAPER",
    "SAVE",
    "HEARTBEAT",
    "SUBMIT",
    "RESUME",
    "ACK",
    "ERROR",
}


class ProtocolError(Exception):
    """Raised when a framed TCP message is malformed or exceeds size bounds."""


class ConnectionClosedError(EOFError):
    """Raised when the peer closes the TCP connection cleanly or mid-frame."""


def encode_message(payload: Dict[str, Any], max_bytes: int = 65536) -> bytes:
    """Serialize a dictionary to JSON and prepend a 4-byte big-endian length header."""
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(body) > max_bytes:
        raise ProtocolError(f"Message size {len(body)} exceeds max_bytes={max_bytes}")
    return struct.pack(HEADER_FORMAT, len(body)) + body


def decode_message(body: bytes) -> Dict[str, Any]:
    """Decode UTF-8 JSON payload and validate basic structure."""
    try:
        obj = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"Invalid JSON payload: {exc}") from exc
    if not isinstance(obj, dict) or "type" not in obj:
        raise ProtocolError("Message must be a JSON object with a 'type' field")
    if obj["type"] not in VALID_MESSAGE_TYPES:
        raise ProtocolError(f"Unsupported message type: {obj['type']}")
    return obj


def recv_exact(sock: socket.socket, n: int) -> bytes:
    """Read exactly n bytes from a blocking TCP socket, handling partial reads."""
    chunks = []
    remaining = n
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionClosedError("Peer closed connection during recv")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_frame(sock: socket.socket, max_bytes: int = 65536, read_timeout: Optional[float] = None) -> Dict[str, Any]:
    """Receive one length-prefixed JSON message from a blocking socket."""
    header = recv_exact(sock, HEADER_SIZE)
    (length,) = struct.unpack(HEADER_FORMAT, header)
    if length == 0 or length > max_bytes:
        raise ProtocolError(f"Invalid frame length: {length} (max={max_bytes})")

    prev_timeout = sock.gettimeout()
    try:
        if read_timeout is not None:
            sock.settimeout(read_timeout)
        body = recv_exact(sock, length)
    finally:
        if read_timeout is not None:
            sock.settimeout(prev_timeout)

    return decode_message(body)


def send_frame(sock: socket.socket, payload: Dict[str, Any], max_bytes: int = 65536) -> None:
    """Send one length-prefixed JSON message over a blocking socket."""
    frame = encode_message(payload, max_bytes=max_bytes)
    sock.sendall(frame)


async def async_recv_frame(
    reader: asyncio.StreamReader,
    max_bytes: int = 65536,
    idle_timeout: Optional[float] = None,
    read_timeout: Optional[float] = None,
) -> Dict[str, Any]:
    """Receive one length-prefixed JSON message from an asyncio StreamReader."""
    try:
        header_coro = reader.readexactly(HEADER_SIZE)
        header = await (asyncio.wait_for(header_coro, timeout=idle_timeout) if idle_timeout else header_coro)
    except asyncio.IncompleteReadError as exc:
        raise ConnectionClosedError("Peer closed connection before frame header") from exc

    (length,) = struct.unpack(HEADER_FORMAT, header)
    if length == 0 or length > max_bytes:
        raise ProtocolError(f"Invalid frame length: {length} (max={max_bytes})")

    try:
        body_coro = reader.readexactly(length)
        body = await (asyncio.wait_for(body_coro, timeout=read_timeout) if read_timeout else body_coro)
    except asyncio.IncompleteReadError as exc:
        raise ConnectionClosedError("Peer closed connection mid-frame") from exc

    return decode_message(body)


async def async_send_frame(
    writer: asyncio.StreamWriter,
    payload: Dict[str, Any],
    max_bytes: int = 65536,
) -> None:
    """Send one length-prefixed JSON message over an asyncio StreamWriter."""
    frame = encode_message(payload, max_bytes=max_bytes)
    writer.write(frame)
    await writer.drain()


def configure_socket(
    sock: socket.socket,
    tcp_nodelay: bool = True,
    so_keepalive: bool = True,
    keepalive_idle_sec: int = 30,
    keepalive_interval_sec: int = 10,
    keepalive_count: int = 3,
    sndbuf_bytes: int = 0,
    rcvbuf_bytes: int = 0,
) -> None:
    """Apply TCP tuning and keep-alive options cross-platform (Windows & Linux)."""
    if sock is None:
        return

    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1 if tcp_nodelay else 0)
    except OSError:
        pass

    if sndbuf_bytes > 0:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, sndbuf_bytes)
        except OSError:
            pass

    if rcvbuf_bytes > 0:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf_bytes)
        except OSError:
            pass

    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1 if so_keepalive else 0)
        if so_keepalive:
            if sys.platform == "win32" and hasattr(socket, "SIO_KEEPALIVE_VALS"):
                # Windows expects milliseconds for idle time and probe interval.
                # asyncio TransportSocket wraps the real socket in _sock and omits ioctl.
                target = sock if hasattr(sock, "ioctl") else getattr(sock, "_sock", None)
                if target is not None and hasattr(target, "ioctl"):
                    target.ioctl(
                        socket.SIO_KEEPALIVE_VALS,
                        (1, int(keepalive_idle_sec * 1000), int(keepalive_interval_sec * 1000)),
                    )
            else:
                if hasattr(socket, "TCP_KEEPIDLE"):
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, int(keepalive_idle_sec))
                if hasattr(socket, "TCP_KEEPINTVL"):
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, int(keepalive_interval_sec))
                if hasattr(socket, "TCP_KEEPCNT"):
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, int(keepalive_count))
    except (OSError, AttributeError):
        pass


# --- Message Constructors ---

def make_login(student_id: str, seq: int = 1, exam_id: str = "CS301-MIDTERM") -> Dict[str, Any]:
    return {"type": "LOGIN", "seq": seq, "student_id": student_id, "exam_id": exam_id}


def make_get_paper(session_token: str, seq: int) -> Dict[str, Any]:
    return {"type": "GET_PAPER", "seq": seq, "session_token": session_token}


def make_save(session_token: str, seq: int, question_id: str, answer: str) -> Dict[str, Any]:
    return {
        "type": "SAVE",
        "seq": seq,
        "session_token": session_token,
        "question_id": question_id,
        "answer": answer,
    }


def make_heartbeat(session_token: str, seq: int) -> Dict[str, Any]:
    return {"type": "HEARTBEAT", "seq": seq, "session_token": session_token}


def make_submit(session_token: str, seq: int) -> Dict[str, Any]:
    return {"type": "SUBMIT", "seq": seq, "session_token": session_token}


def make_resume(session_token: str, seq: int, student_id: str = "") -> Dict[str, Any]:
    msg: Dict[str, Any] = {"type": "RESUME", "seq": seq, "session_token": session_token}
    if student_id:
        msg["student_id"] = student_id
    return msg


def make_ack(ack_type: str, seq: int, remaining_sec: float, **extra: Any) -> Dict[str, Any]:
    resp: Dict[str, Any] = {
        "type": "ACK",
        "ack_type": ack_type,
        "seq": seq,
        "status": "OK",
        "remaining_sec": round(max(0.0, remaining_sec), 3),
    }
    resp.update(extra)
    return resp


def make_error(ack_type: str, seq: int, code: str, message: str, remaining_sec: float = 0.0) -> Dict[str, Any]:
    return {
        "type": "ERROR",
        "ack_type": ack_type,
        "seq": seq,
        "status": "ERROR",
        "code": code,
        "message": message,
        "remaining_sec": round(max(0.0, remaining_sec), 3),
    }
