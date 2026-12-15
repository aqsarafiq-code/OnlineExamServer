"""V1: Thread-per-connection TCP exam server."""

import logging
import socket
import threading
from typing import Optional, Set

from config import ServerConfig
from engine import ExamService
from protocol import (
    ConnectionClosedError,
    ProtocolError,
    configure_socket,
    make_error,
    recv_frame,
    send_frame,
)

logger = logging.getLogger("exam.server.threaded")


class ThreadedExamServer:
    """Thread-per-connection TCP server sharing ExamService logic."""

    def __init__(self, config: ServerConfig) -> None:
        self.config = config
        self.service = ExamService(config)
        self._stop_event = threading.Event()
        self._server_sock: Optional[socket.socket] = None
        self._sock_lock = threading.Lock()
        self._active_sockets: Set[socket.socket] = set()
        self._client_threads: Set[threading.Thread] = set()
        self._ready_event = threading.Event()
        self.bound_port: int = config.port

    def start(self, block: bool = True) -> None:
        """Bind listening socket, start metrics logger, and accept connections."""
        self.service.metrics.start_periodic_logging()
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if self.config.rcvbuf_bytes > 0:
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, self.config.rcvbuf_bytes)
            except OSError:
                pass
        sock.bind((self.config.host, self.config.port))
        sock.listen(self.config.backlog)
        sock.settimeout(0.5)

        self._server_sock = sock
        self.bound_port = sock.getsockname()[1]
        self._ready_event.set()
        logger.info(
            "ThreadedExamServer listening on %s:%d (backlog=%d, flush=%s, nodelay=%s)",
            self.config.host,
            self.bound_port,
            self.config.backlog,
            self.config.flush_policy,
            self.config.tcp_nodelay,
        )

        if block:
            self._accept_loop()
        else:
            t = threading.Thread(target=self._accept_loop, name="threaded-accept", daemon=True)
            t.start()

    def wait_ready(self, timeout: float = 5.0) -> bool:
        return self._ready_event.wait(timeout)

    def _accept_loop(self) -> None:
        assert self._server_sock is not None
        while not self._stop_event.is_set():
            try:
                client_sock, addr = self._server_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            client_ip = addr[0]
            allowed, reason = self.service.limits.try_accept(client_ip)
            if not allowed:
                self.service.metrics.record_rejected(reason)
                try:
                    send_frame(
                        client_sock,
                        make_error("CONNECT", 0, reason, "Server connection limit reached"),
                        max_bytes=self.config.max_message_bytes,
                    )
                except Exception:
                    pass
                try:
                    client_sock.close()
                except OSError:
                    pass
                continue

            self.service.metrics.record_accept()
            configure_socket(
                client_sock,
                tcp_nodelay=self.config.tcp_nodelay,
                so_keepalive=self.config.so_keepalive,
                keepalive_idle_sec=self.config.keepalive_idle_sec,
                keepalive_interval_sec=self.config.keepalive_interval_sec,
                keepalive_count=self.config.keepalive_count,
                sndbuf_bytes=self.config.sndbuf_bytes,
                rcvbuf_bytes=self.config.rcvbuf_bytes,
            )

            with self._sock_lock:
                self._active_sockets.add(client_sock)

            t = threading.Thread(
                target=self._handle_client,
                args=(client_sock, client_ip),
                daemon=True,
            )
            with self._sock_lock:
                self._client_threads.add(t)
            try:
                t.start()
            except RuntimeError as exc:
                # Thread creation can fail at high connection counts on constrained OS limits
                logger.error("Thread creation failed for %s: %s", client_ip, exc)
                self.service.metrics.record_rejected("THREAD_SPAWN_FAILED")
                self.service.limits.release_connection(client_ip)
                self.service.metrics.record_disconnect()
                with self._sock_lock:
                    self._active_sockets.discard(client_sock)
                    self._client_threads.discard(t)
                try:
                    client_sock.close()
                except OSError:
                    pass

    def _handle_client(self, client_sock: socket.socket, client_ip: str) -> None:
        first_msg = True
        try:
            while not self._stop_event.is_set():
                wait_timeout = (
                    self.config.handshake_timeout_sec if first_msg else self.config.idle_timeout_sec
                )
                client_sock.settimeout(wait_timeout)
                msg = recv_frame(
                    client_sock,
                    max_bytes=self.config.max_message_bytes,
                    read_timeout=self.config.read_timeout_sec,
                )
                first_msg = False
                resp = self.service.handle_message(msg, client_ip)
                send_frame(client_sock, resp, max_bytes=self.config.max_message_bytes)

                if self.config.server_closes_on_logout and msg.get("type") == "SUBMIT":
                    break
        except socket.timeout:
            self.service.metrics.record_timeout()
        except ConnectionClosedError:
            pass
        except ProtocolError as exc:
            self.service.metrics.record_protocol_error()
            logger.debug("Protocol error from %s: %s", client_ip, exc)
            try:
                send_frame(
                    client_sock,
                    make_error("PROTOCOL", 0, "PROTOCOL_ERROR", str(exc)),
                    max_bytes=self.config.max_message_bytes,
                )
            except Exception:
                pass
        except OSError:
            pass
        finally:
            self.service.limits.release_connection(client_ip)
            self.service.metrics.record_disconnect()
            with self._sock_lock:
                self._active_sockets.discard(client_sock)
                self._client_threads.discard(threading.current_thread())
            try:
                client_sock.close()
            except OSError:
                pass

    def stop(self) -> dict:
        """Gracefully close listening socket, client sockets, metrics, and DB."""
        self._stop_event.set()
        if self._server_sock is not None:
            try:
                self._server_sock.close()
            except OSError:
                pass
        with self._sock_lock:
            sockets = list(self._active_sockets)
        for s in sockets:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                s.close()
            except OSError:
                pass
        summary = self.service.close()
        logger.info("ThreadedExamServer stopped. Total requests=%d", summary.get("total_requests", 0))
        return summary
