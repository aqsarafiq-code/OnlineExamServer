"""Configuration settings for the Online Exam Server and clients."""

from dataclasses import dataclass, field
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent


@dataclass
class ServerConfig:
    """Central configuration for threaded and asyncio exam servers."""

    # Network and server mode
    mode: str = "async"  # "threaded" or "async"
    host: str = "127.0.0.1"
    port: int = 9000
    backlog: int = 512

    # Exam settings
    exam_id: str = "CS301-MIDTERM"
    exam_title: str = "Computer Networks Mid-Term Exam"
    exam_duration_sec: int = 3600  # 60 minutes

    # Storage and durability (F5)
    db_path: str = str(BASE_DIR / "database" / "exam.db")
    flush_policy: str = "per_save"  # "per_save" or "group_commit"
    synchronous_mode: str = "FULL"  # "FULL" or "NORMAL"
    group_commit_ms: int = 25
    group_commit_max_batch: int = 64

    # Framing and message bounds (F2)
    max_message_bytes: int = 65536

    # Timeouts and dead-peer detection (F7)
    handshake_timeout_sec: float = 10.0  # Max wait before first valid message
    read_timeout_sec: float = 15.0       # Max wait to finish an in-progress frame
    idle_timeout_sec: float = 90.0       # Max idle time without SAVE/HEARTBEAT
    so_keepalive: bool = True
    keepalive_idle_sec: int = 30
    keepalive_interval_sec: int = 10
    keepalive_count: int = 3

    # TCP socket tuning (E4, E8)
    tcp_nodelay: bool = True
    sndbuf_bytes: int = 0  # 0 means keep OS default
    rcvbuf_bytes: int = 0  # 0 means keep OS default
    server_closes_on_logout: bool = False  # Controls which side holds TIME_WAIT

    # Overload protection and NAT-aware limits (F8, E7)
    limits_enabled: bool = True
    max_connections: int = 2500
    max_inflight: int = 1000
    max_conn_per_ip: int = 500          # Looser pre-login IP cap for campus NAT labs
    prelogin_rate_per_sec: float = 200.0
    prelogin_burst: float = 300.0
    session_rate_per_sec: float = 20.0   # Strict per-session-token rate limit
    session_burst: float = 40.0

    # Observability (F9)
    log_dir: str = str(BASE_DIR / "logs")
    metrics_interval_sec: float = 2.0
    log_level: str = "INFO"


DEFAULT_PAPER = {
    "exam_id": "CS301-MIDTERM",
    "title": "Computer Networks Mid-Term Exam",
    "questions": [
        {
            "id": "Q1",
            "prompt": "Which TCP mechanism prevents a fast sender from overwhelming a slow receiver's buffer?",
            "options": ["A. Congestion window", "B. Flow control (rwnd)", "C. Nagle's algorithm", "D. SYN cookies"],
        },
        {
            "id": "Q2",
            "prompt": "Why does TCP TIME_WAIT typically last 2*MSL on the active closer?",
            "options": [
                "A. To allow delayed duplicates to drain and last ACK retransmission",
                "B. To flush SQLite WAL files",
                "C. To disable Nagling",
                "D. To reset congestion control to slow start",
            ],
        },
        {
            "id": "Q3",
            "prompt": "Which socket option disables Nagle's algorithm for low-latency small writes?",
            "options": ["A. SO_KEEPALIVE", "B. SO_REUSEADDR", "C. TCP_NODELAY", "D. SO_RCVBUF"],
        },
        {
            "id": "Q4",
            "prompt": "In a shared campus NAT lab, which rate-limiting strategy avoids locking out legitimate students?",
            "options": [
                "A. Strict 1-connection-per-IP limit",
                "B. Per-session-token limits with looser per-IP limits",
                "C. Dropping all SYN packets",
                "D. Disabling keep-alives",
            ],
        },
        {
            "id": "Q5",
            "prompt": "What guarantees an exam client does not lose an acknowledged answer after a server crash?",
            "options": [
                "A. Sending ACK before disk write",
                "B. Durable storage flush before sending ACK",
                "C. Using UDP instead of TCP",
                "D. Decreasing SO_SNDBUF",
            ],
        },
    ],
}
