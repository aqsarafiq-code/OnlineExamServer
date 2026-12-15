"""V3: Event-driven asyncio TCP exam server."""

import asyncio
import logging
from typing import Optional, Set

from config import ServerConfig
from engine import ExamService
from protocol import (
    ConnectionClosedError,
    ProtocolError,
    async_recv_frame,
    async_send_frame,
    configure_socket,
    make_error,
)

logger = logging.getLogger("exam.server.async")


class AsyncExamServer:
    """Asyncio event-driven TCP server sharing ExamService logic."""

    def __init__(self, config: ServerConfig) -> None:
        self.config = config
        self.service = ExamService(config)
        self._server: Optional[asyncio.AbstractServer] = None
        self._writers: Set[asyncio.StreamWriter] = set()
        self._stop_event: Optional[asyncio.Event] = None
        self.bound_port: int = config.port

    async def serve(self) -> dict:
        """Start asyncio TCP server and run until stop_event is triggered."""
        self._stop_event = asyncio.Event()
        self.service.metrics.start_periodic_logging()

        self._server = await asyncio.start_server(
            self._handle_client,
            host=self.config.host,
            port=self.config.port,
            backlog=self.config.backlog,
            reuse_address=True,
        )
        sockets = self._server.sockets
        if sockets:
            self.bound_port = sockets[0].getsockname()[1]

        logger.info(
            "AsyncExamServer listening on %s:%d (backlog=%d, flush=%s, nodelay=%s)",
            self.config.host,
            self.bound_port,
            self.config.backlog,
            self.config.flush_policy,
            self.config.tcp_nodelay,
        )

        try:
            await self._stop_event.wait()
        finally:
            await self.shutdown()
        return self.service.close()

    def request_stop(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        client_ip = peer[0] if isinstance(peer, tuple) and peer else "unknown"

        allowed, reason = self.service.limits.try_accept(client_ip)
        if not allowed:
            self.service.metrics.record_rejected(reason)
            try:
                await async_send_frame(
                    writer,
                    make_error("CONNECT", 0, reason, "Server connection limit reached"),
                    max_bytes=self.config.max_message_bytes,
                )
            except Exception:
                pass
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            return

        self.service.metrics.record_accept()
        self._writers.add(writer)

        sock = writer.get_extra_info("socket")
        configure_socket(
            sock,
            tcp_nodelay=self.config.tcp_nodelay,
            so_keepalive=self.config.so_keepalive,
            keepalive_idle_sec=self.config.keepalive_idle_sec,
            keepalive_interval_sec=self.config.keepalive_interval_sec,
            keepalive_count=self.config.keepalive_count,
            sndbuf_bytes=self.config.sndbuf_bytes,
            rcvbuf_bytes=self.config.rcvbuf_bytes,
        )

        first_msg = True
        try:
            while self._stop_event is not None and not self._stop_event.is_set():
                wait_timeout = (
                    self.config.handshake_timeout_sec if first_msg else self.config.idle_timeout_sec
                )
                msg = await async_recv_frame(
                    reader,
                    max_bytes=self.config.max_message_bytes,
                    idle_timeout=wait_timeout,
                    read_timeout=self.config.read_timeout_sec,
                )
                first_msg = False

                # Offload durable SQLite operations so the asyncio loop never blocks
                resp = await asyncio.to_thread(self.service.handle_message, msg, client_ip)
                await async_send_frame(writer, resp, max_bytes=self.config.max_message_bytes)

                if self.config.server_closes_on_logout and msg.get("type") == "SUBMIT":
                    break
        except asyncio.TimeoutError:
            self.service.metrics.record_timeout()
        except (ConnectionClosedError, ConnectionResetError, BrokenPipeError):
            pass
        except ProtocolError as exc:
            self.service.metrics.record_protocol_error()
            logger.debug("Protocol error from %s: %s", client_ip, exc)
            try:
                await async_send_frame(
                    writer,
                    make_error("PROTOCOL", 0, "PROTOCOL_ERROR", str(exc)),
                    max_bytes=self.config.max_message_bytes,
                )
            except Exception:
                pass
        except OSError:
            pass
        finally:
            self._writers.discard(writer)
            self.service.limits.release_connection(client_ip)
            self.service.metrics.record_disconnect()
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def shutdown(self) -> None:
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
        for w in list(self._writers):
            w.close()
        if self._writers:
            await asyncio.gather(*(w.wait_closed() for w in list(self._writers)), return_exceptions=True)
        logger.info("AsyncExamServer stopped.")
