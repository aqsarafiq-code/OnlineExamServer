import json
import socket
import struct


HEADER_SIZE = 4
MAX_MESSAGE_SIZE = 1024 * 1024


class ProtocolError(Exception):
    """Raised when a TCP message is incomplete or invalid."""


def send_message(sock, message):
    """Send a JSON message with a 4-byte length header."""
    data = json.dumps(message).encode("utf-8")

    if len(data) > MAX_MESSAGE_SIZE:
        raise ValueError("Message is too large")

    header = struct.pack("!I", len(data))
    sock.sendall(header + data)


def receive_message(sock):
    """Receive one complete JSON message from a TCP socket."""
    header = receive_exactly(sock, HEADER_SIZE)

    if header is None:
        return None

    message_size = struct.unpack("!I", header)[0]

    if message_size > MAX_MESSAGE_SIZE:
        raise ProtocolError("Message is too large")

    data = receive_exactly(sock, message_size)

    if data is None:
        raise ProtocolError("Connection closed in the middle of a message")

    try:
        message = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ProtocolError("Message is not valid JSON") from error

    if not isinstance(message, dict):
        raise ProtocolError("Top-level JSON value must be an object")

    return message


def receive_exactly(sock, byte_count):
    """Read exactly byte_count bytes, or return None at a clean close."""
    chunks = []
    received = 0

    while received < byte_count:
        chunk = sock.recv(byte_count - received)

        if not chunk:
            if received == 0:
                return None
            raise ProtocolError("Connection closed before all bytes arrived")

        chunks.append(chunk)
        received += len(chunk)

    return b"".join(chunks)
