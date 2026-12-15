"""Main CLI entry point for starting the Online Exam Server (threaded or async)."""

import argparse
import asyncio
import logging
import signal
import sys
import threading

from config import ServerConfig
from server_async import AsyncExamServer
from server_threaded import ThreadedExamServer


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Scalable Online-Exam TCP Server (V1 Threaded & V3 Asyncio)"
    )
    p.add_argument("--mode", choices=["threaded", "async"], default="async", help="Server concurrency model")
    p.add_argument("--host", default="127.0.0.1", help="Bind IP address (default: 127.0.0.1)")
    p.add_argument("--port", type=int, default=9000, help="Listen TCP port (default: 9000)")
    p.add_argument("--backlog", type=int, default=512, help="listen() backlog size (default: 512)")

    p.add_argument(
        "--flush-policy",
        choices=["per_save", "group_commit"],
        default="per_save",
        help="SQLite durability flush policy",
    )
    p.add_argument("--sync-mode", choices=["FULL", "NORMAL"], default="FULL", help="SQLite PRAGMA synchronous")
    p.add_argument("--group-commit-ms", type=int, default=25, help="Group-commit batch window in ms")

    p.add_argument("--nodelay", dest="tcp_nodelay", action="store_true", default=True, help="Enable TCP_NODELAY")
    p.add_argument("--no-nodelay", dest="tcp_nodelay", action="store_false", help="Disable TCP_NODELAY (Nagle on)")
    p.add_argument("--keepalive", dest="so_keepalive", action="store_true", default=True, help="Enable SO_KEEPALIVE")
    p.add_argument("--no-keepalive", dest="so_keepalive", action="store_false", help="Disable SO_KEEPALIVE")
    p.add_argument("--keepalive-idle", type=int, default=30, help="Keep-alive idle seconds")
    p.add_argument("--keepalive-interval", type=int, default=10, help="Keep-alive probe interval seconds")

    p.add_argument("--sndbuf", type=int, default=0, help="SO_SNDBUF bytes (0 = OS default)")
    p.add_argument("--rcvbuf", type=int, default=0, help="SO_RCVBUF bytes (0 = OS default)")
    p.add_argument("--server-closes", action="store_true", default=False, help="Server closes socket after SUBMIT")

    p.add_argument("--handshake-timeout", type=float, default=10.0, help="Timeout waiting for first frame (s)")
    p.add_argument("--read-timeout", type=float, default=15.0, help="Timeout to complete a frame (s)")
    p.add_argument("--idle-timeout", type=float, default=90.0, help="Idle timeout between frames (s)")

    p.add_argument("--no-limits", dest="limits_enabled", action="store_false", default=True, help="Disable limits")
    p.add_argument("--max-connections", type=int, default=2500, help="Global max concurrent connections")
    p.add_argument("--max-inflight", type=int, default=1000, help="Global max in-flight requests")
    p.add_argument("--max-conn-per-ip", type=int, default=500, help="Per-IP connection cap (NAT-aware)")
    p.add_argument("--prelogin-rate", type=float, default=200.0, help="Pre-login req/s per IP")
    p.add_argument("--session-rate", type=float, default=20.0, help="Post-login req/s per session token")

    p.add_argument("--exam-duration", type=int, default=3600, help="Exam duration in seconds")
    p.add_argument("--db-path", default=ServerConfig.db_path, help="SQLite database path")
    p.add_argument("--log-dir", default=ServerConfig.log_dir, help="Directory for metrics CSV/JSON logs")
    p.add_argument("--metrics-interval", type=float, default=2.0, help="Metrics snapshot interval (s)")
    p.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return p


def config_from_args(args: argparse.Namespace) -> ServerConfig:
    return ServerConfig(
        mode=args.mode,
        host=args.host,
        port=args.port,
        backlog=args.backlog,
        flush_policy=args.flush_policy,
        synchronous_mode=args.sync_mode,
        group_commit_ms=args.group_commit_ms,
        tcp_nodelay=args.tcp_nodelay,
        so_keepalive=args.so_keepalive,
        keepalive_idle_sec=args.keepalive_idle,
        keepalive_interval_sec=args.keepalive_interval,
        sndbuf_bytes=args.sndbuf,
        rcvbuf_bytes=args.rcvbuf,
        server_closes_on_logout=args.server_closes,
        handshake_timeout_sec=args.handshake_timeout,
        read_timeout_sec=args.read_timeout,
        idle_timeout_sec=args.idle_timeout,
        limits_enabled=args.limits_enabled,
        max_connections=args.max_connections,
        max_inflight=args.max_inflight,
        max_conn_per_ip=args.max_conn_per_ip,
        prelogin_rate_per_sec=args.prelogin_rate,
        session_rate_per_sec=args.session_rate,
        exam_duration_sec=args.exam_duration,
        db_path=args.db_path,
        log_dir=args.log_dir,
        metrics_interval_sec=args.metrics_interval,
        log_level=args.log_level,
    )


def run_threaded(cfg: ServerConfig) -> None:
    server = ThreadedExamServer(cfg)
    stop_once = threading.Event()

    def _handle_sig(signum, frame):
        if not stop_once.is_set():
            stop_once.set()
            server.stop()

    signal.signal(signal.SIGINT, _handle_sig)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_sig)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, _handle_sig)

    try:
        server.start(block=True)
    except KeyboardInterrupt:
        pass
    finally:
        if not stop_once.is_set():
            stop_once.set()
            server.stop()


async def _run_async_main(cfg: ServerConfig) -> None:
    server = AsyncExamServer(cfg)
    loop = asyncio.get_running_loop()

    def _request_stop():
        server.request_stop()

    for sig in (signal.SIGINT, getattr(signal, "SIGTERM", None), getattr(signal, "SIGBREAK", None)):
        if sig is not None:
            try:
                loop.add_signal_handler(sig, _request_stop)
            except (NotImplementedError, RuntimeError):
                # Windows ProactorEventLoop falls back to signal.signal
                signal.signal(sig, lambda s, f: loop.call_soon_threadsafe(_request_stop))

    await server.serve()


def main() -> None:
    parser = build_arg_parser()
    args = parser.parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    cfg = config_from_args(args)

    if cfg.mode == "threaded":
        run_threaded(cfg)
    else:
        try:
            asyncio.run(_run_async_main(cfg))
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
