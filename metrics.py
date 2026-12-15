"""Performance metrics, latency histograms, resource sampling, and CSV/JSON logging."""

import csv
import ctypes
import json
import math
import os
import sys
import threading
import time
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


def percentile(values: List[float], p: float) -> float:
    """Compute percentile p (0-100) using linear interpolation."""
    if not values:
        return 0.0
    s = sorted(values)
    if len(s) == 1:
        return s[0]
    k = (len(s) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return s[int(k)]
    return s[f] * (c - k) + s[c] * (k - f)


def summarize_latencies(values: List[float]) -> Dict[str, float]:
    """Return count, mean, p50, p95, p99, max in milliseconds."""
    if not values:
        return {"count": 0, "mean_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    return {
        "count": len(values),
        "mean_ms": round(sum(values) / len(values), 3),
        "p50_ms": round(percentile(values, 50), 3),
        "p95_ms": round(percentile(values, 95), 3),
        "p99_ms": round(percentile(values, 99), 3),
        "max_ms": round(max(values), 3),
    }


def jains_fairness_index(values: List[float]) -> float:
    """Compute Jain's fairness index J = (sum x)^2 / (n * sum x^2), in [1/n, 1]."""
    clean = [v for v in values if v > 0]
    if not clean:
        return 1.0
    n = len(clean)
    s1 = sum(clean)
    s2 = sum(v * v for v in clean)
    if s2 == 0:
        return 1.0
    return (s1 * s1) / (n * s2)


def mean_and_ci95(values: List[float]) -> Tuple[float, float]:
    """Return (mean, half_width_95_ci) for a list of sample measurements."""
    if not values:
        return 0.0, 0.0
    n = len(values)
    mean = sum(values) / n
    if n < 2:
        return mean, 0.0
    var = sum((v - mean) ** 2 for v in values) / (n - 1)
    se = math.sqrt(var / n)
    # Approximate t_{0.975, df} for small n (common n=5 -> 2.776)
    t_table = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262}
    t_val = t_table.get(n - 1, 1.96)
    return mean, t_val * se


def get_process_resources() -> Dict[str, Any]:
    """Return RSS memory (MB), process CPU seconds, and thread count."""
    rss_mb = 0.0
    if sys.platform == "win32":
        try:
            class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("cb", ctypes.c_ulong),
                    ("PageFaultCount", ctypes.c_ulong),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            from ctypes import wintypes

            counters = PROCESS_MEMORY_COUNTERS()
            counters.cb = ctypes.sizeof(PROCESS_MEMORY_COUNTERS)
            k32 = ctypes.windll.kernel32
            k32.GetCurrentProcess.restype = wintypes.HANDLE
            fn = k32.K32GetProcessMemoryInfo
            fn.argtypes = [wintypes.HANDLE, ctypes.POINTER(PROCESS_MEMORY_COUNTERS), wintypes.DWORD]
            fn.restype = wintypes.BOOL
            handle = k32.GetCurrentProcess()
            if fn(handle, ctypes.byref(counters), counters.cb):
                rss_mb = counters.WorkingSetSize / (1024.0 * 1024.0)
        except Exception:
            rss_mb = 0.0
    else:
        try:
            import resource

            usage = resource.getrusage(resource.RUSAGE_SELF)
            rss_mb = usage.ru_maxrss / 1024.0
        except Exception:
            rss_mb = 0.0

    return {
        "pid": os.getpid(),
        "rss_mb": round(rss_mb, 2),
        "cpu_sec": round(time.process_time(), 3),
        "threads": threading.active_count(),
    }


class ServerMetrics:
    """Collects server-side counters, request latencies, and periodic snapshots."""

    def __init__(self, mode: str, log_dir: str, snapshot_interval_sec: float = 2.0) -> None:
        self.mode = mode
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.snapshot_interval_sec = max(0.5, float(snapshot_interval_sec))
        self.start_wall = time.time()
        self.start_cpu = time.process_time()

        self._lock = threading.Lock()
        self.total_accepts = 0
        self.active_connections = 0
        self.peak_connections = 0
        self.rejected_connections = 0
        self.timeouts = 0
        self.protocol_errors = 0
        self.total_requests = 0
        self.requests_by_type: Dict[str, int] = defaultdict(int)
        self.errors_by_code: Dict[str, int] = defaultdict(int)
        self.latencies_ms: Dict[str, List[float]] = defaultdict(list)

        ts = time.strftime("%Y%m%d_%H%M%S")
        self.csv_path = self.log_dir / f"server_metrics_{mode}_{ts}.csv"
        self.summary_path = self.log_dir / f"server_summary_{mode}_{ts}.json"
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def record_accept(self) -> None:
        with self._lock:
            self.total_accepts += 1
            self.active_connections += 1
            if self.active_connections > self.peak_connections:
                self.peak_connections = self.active_connections

    def record_disconnect(self) -> None:
        with self._lock:
            self.active_connections = max(0, self.active_connections - 1)

    def record_rejected(self, reason: str) -> None:
        with self._lock:
            self.rejected_connections += 1
            self.errors_by_code[reason] += 1

    def record_timeout(self) -> None:
        with self._lock:
            self.timeouts += 1

    def record_protocol_error(self) -> None:
        with self._lock:
            self.protocol_errors += 1

    def record_request(self, req_type: str, latency_ms: float, error_code: str = "") -> None:
        with self._lock:
            self.total_requests += 1
            self.requests_by_type[req_type] += 1
            self.latencies_ms[req_type].append(latency_ms)
            self.latencies_ms["ALL"].append(latency_ms)
            if error_code:
                self.errors_by_code[error_code] += 1

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            all_lat = list(self.latencies_ms.get("ALL", []))
            res = get_process_resources()
            return {
                "timestamp": round(time.time(), 3),
                "elapsed_sec": round(time.time() - self.start_wall, 2),
                "mode": self.mode,
                "total_accepts": self.total_accepts,
                "active_connections": self.active_connections,
                "peak_connections": self.peak_connections,
                "rejected_connections": self.rejected_connections,
                "timeouts": self.timeouts,
                "protocol_errors": self.protocol_errors,
                "total_requests": self.total_requests,
                "requests_by_type": dict(self.requests_by_type),
                "errors_by_code": dict(self.errors_by_code),
                "all_latency": summarize_latencies(all_lat),
                "by_type_latency": {k: summarize_latencies(v) for k, v in self.latencies_ms.items() if k != "ALL"},
                "resources": res,
            }

    def start_periodic_logging(self) -> None:
        self._thread = threading.Thread(target=self._log_loop, name="metrics-logger", daemon=True)
        self._thread.start()

    def _log_loop(self) -> None:
        fieldnames = [
            "elapsed_sec",
            "active_connections",
            "peak_connections",
            "total_accepts",
            "rejected_connections",
            "timeouts",
            "total_requests",
            "mean_ms",
            "p95_ms",
            "p99_ms",
            "rss_mb",
            "cpu_sec",
            "threads",
        ]
        with open(self.csv_path, "w", newline="", encoding="utf-8") as fp:
            writer = csv.DictWriter(fp, fieldnames=fieldnames)
            writer.writeheader()
            while not self._stop_event.wait(self.snapshot_interval_sec):
                snap = self.snapshot()
                lat = snap["all_latency"]
                res = snap["resources"]
                writer.writerow(
                    {
                        "elapsed_sec": snap["elapsed_sec"],
                        "active_connections": snap["active_connections"],
                        "peak_connections": snap["peak_connections"],
                        "total_accepts": snap["total_accepts"],
                        "rejected_connections": snap["rejected_connections"],
                        "timeouts": snap["timeouts"],
                        "total_requests": snap["total_requests"],
                        "mean_ms": lat["mean_ms"],
                        "p95_ms": lat["p95_ms"],
                        "p99_ms": lat["p99_ms"],
                        "rss_mb": res["rss_mb"],
                        "cpu_sec": res["cpu_sec"],
                        "threads": res["threads"],
                    }
                )
                fp.flush()

    def stop_and_flush(self) -> Dict[str, Any]:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=2.0)
        snap = self.snapshot()
        with open(self.summary_path, "w", encoding="utf-8") as fp:
            json.dump(snap, fp, indent=2)
        return snap
