"""Connection bounds, in-flight request limits, and NAT-aware rate limiting."""

import threading
import time
from collections import defaultdict
from typing import Dict, Tuple

from config import ServerConfig


class TokenBucket:
    """Thread-safe token bucket rate limiter."""

    def __init__(self, rate_per_sec: float, capacity: float) -> None:
        self.rate = max(0.1, float(rate_per_sec))
        self.capacity = max(1.0, float(capacity))
        self.tokens = self.capacity
        self.last_refill = time.monotonic()

    def allow(self, cost: float = 1.0) -> bool:
        now = time.monotonic()
        elapsed = max(0.0, now - self.last_refill)
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
        self.last_refill = now
        if self.tokens >= cost:
            self.tokens -= cost
            return True
        return False


class ConnectionLimiter:
    """Enforces global bounds and NAT-aware per-IP / per-session limits."""

    def __init__(self, config: ServerConfig) -> None:
        self.enabled = bool(config.limits_enabled)
        self.max_connections = int(config.max_connections)
        self.max_inflight = int(config.max_inflight)
        self.max_conn_per_ip = int(config.max_conn_per_ip)
        self.prelogin_rate = float(config.prelogin_rate_per_sec)
        self.prelogin_burst = float(config.prelogin_burst)
        self.session_rate = float(config.session_rate_per_sec)
        self.session_burst = float(config.session_burst)

        self._lock = threading.Lock()
        self.active_connections = 0
        self.inflight_requests = 0
        self._ip_conns: Dict[str, int] = defaultdict(int)
        self._ip_buckets: Dict[str, TokenBucket] = {}
        self._session_buckets: Dict[str, TokenBucket] = {}

    def try_accept(self, client_ip: str) -> Tuple[bool, str]:
        """Check whether a newly accepted TCP connection is within bounds."""
        with self._lock:
            if self.enabled:
                if self.active_connections >= self.max_connections:
                    return False, "MAX_CONNECTIONS"
                if self._ip_conns[client_ip] >= self.max_conn_per_ip:
                    return False, "IP_CONN_LIMIT"
            self.active_connections += 1
            self._ip_conns[client_ip] += 1
            return True, "OK"

    def release_connection(self, client_ip: str) -> None:
        with self._lock:
            self.active_connections = max(0, self.active_connections - 1)
            if self._ip_conns[client_ip] > 1:
                self._ip_conns[client_ip] -= 1
            else:
                self._ip_conns.pop(client_ip, None)

    def try_acquire_inflight(self) -> bool:
        with self._lock:
            if self.enabled and self.inflight_requests >= self.max_inflight:
                return False
            self.inflight_requests += 1
            return True

    def release_inflight(self) -> None:
        with self._lock:
            self.inflight_requests = max(0, self.inflight_requests - 1)

    def check_request_rate(self, client_ip: str, session_token: str = "") -> Tuple[bool, str]:
        """Apply strict per-session limits after login, looser per-IP limits before login."""
        if not self.enabled:
            return True, "OK"

        with self._lock:
            if session_token:
                bucket = self._session_buckets.get(session_token)
                if bucket is None:
                    bucket = TokenBucket(self.session_rate, self.session_burst)
                    self._session_buckets[session_token] = bucket
                if not bucket.allow():
                    return False, "SESSION_RATE_LIMIT"
                return True, "OK"

            bucket = self._ip_buckets.get(client_ip)
            if bucket is None:
                bucket = TokenBucket(self.prelogin_rate, self.prelogin_burst)
                self._ip_buckets[client_ip] = bucket
            if not bucket.allow():
                return False, "IP_PRELOGIN_RATE_LIMIT"
            return True, "OK"

    def snapshot(self) -> Dict[str, int]:
        with self._lock:
            return {
                "active_connections": self.active_connections,
                "inflight_requests": self.inflight_requests,
                "unique_ips": len(self._ip_conns),
            }
