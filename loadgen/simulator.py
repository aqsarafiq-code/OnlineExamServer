"""Configurable asyncio load generator for 100-2000+ simulated exam clients."""

import asyncio
import random
import struct
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from metrics import jains_fairness_index, summarize_latencies
from protocol import (
    HEADER_FORMAT,
    async_recv_frame,
    async_send_frame,
    configure_socket,
    make_get_paper,
    make_heartbeat,
    make_login,
    make_resume,
    make_save,
    make_submit,
)
from loadgen.profiles import assign_profile, sample_rtt_delay_sec


@dataclass
class LoadConfig:
    host: str = "127.0.0.1"
    port: int = 9000
    clients: int = 100
    seed: int = 42
    student_prefix: str = "SIM"

    # Arrival and phase timing
    login_burst_sec: float = 5.0
    saves_per_client: int = 2
    save_interval_sec: float = 1.0  # Use 30.0 for full steady-state exam simulation
    heartbeat_enabled: bool = True
    submit_enabled: bool = True
    submit_burst_sec: float = 2.0

    # Failure & network behavior
    disconnect_prob: float = 0.0
    heterogeneous: bool = False
    persistent: bool = True  # False => new TCP connection per request (E4)
    tcp_nodelay: bool = True
    sndbuf_bytes: int = 0
    rcvbuf_bytes: int = 0
    request_timeout_sec: float = 15.0
    max_retries: int = 3

    # Optional isolated-lab slow clients (E7)
    slow_clients: int = 0
    slow_hold_sec: float = 5.0


@dataclass
class LoadResult:
    clients: int
    seed: int
    duration_sec: float
    total_requests: int
    successful_requests: int
    failed_requests: int
    connect_failures: int
    reconnects: int
    acked_saves: Dict[Tuple[str, str], str] = field(default_factory=dict)
    acked_submits: int = 0
    connect_latency: Dict[str, float] = field(default_factory=dict)
    request_latency: Dict[str, float] = field(default_factory=dict)
    by_type_latency: Dict[str, Dict[str, float]] = field(default_factory=dict)
    by_group_latency: Dict[str, Dict[str, float]] = field(default_factory=dict)
    error_counts: Dict[str, int] = field(default_factory=dict)
    jains_fairness: float = 1.0
    throughput_rps: float = 0.0

    def to_summary_dict(self) -> Dict[str, Any]:
        return {
            "clients": self.clients,
            "seed": self.seed,
            "duration_sec": round(self.duration_sec, 3),
            "total_requests": self.total_requests,
            "successful_requests": self.successful_requests,
            "failed_requests": self.failed_requests,
            "error_rate": round(self.failed_requests / max(1, self.total_requests), 5),
            "connect_failures": self.connect_failures,
            "reconnects": self.reconnects,
            "acked_saves_count": len(self.acked_saves),
            "acked_submits": self.acked_submits,
            "throughput_rps": round(self.throughput_rps, 2),
            "jains_fairness": round(self.jains_fairness, 4),
            "connect_latency": self.connect_latency,
            "request_latency": self.request_latency,
            "by_type_latency": self.by_type_latency,
            "by_group_latency": self.by_group_latency,
            "error_counts": self.error_counts,
        }


class _StatsCollector:
    def __init__(self) -> None:
        self.total_requests = 0
        self.successful_requests = 0
        self.failed_requests = 0
        self.connect_failures = 0
        self.reconnects = 0
        self.acked_submits = 0
        self.acked_saves: Dict[Tuple[str, str], str] = {}
        self.connect_lat_ms: List[float] = []
        self.all_lat_ms: List[float] = []
        self.by_type_ms: Dict[str, List[float]] = defaultdict(list)
        self.by_group_ms: Dict[str, List[float]] = defaultdict(list)
        self.per_client_mean_ms: List[float] = []
        self.error_counts: Dict[str, int] = defaultdict(int)


async def _open_conn(cfg: LoadConfig, stats: _StatsCollector) -> Tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    t0 = time.perf_counter()
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(cfg.host, cfg.port),
        timeout=cfg.request_timeout_sec,
    )
    stats.connect_lat_ms.append((time.perf_counter() - t0) * 1000.0)
    sock = writer.get_extra_info("socket")
    configure_socket(
        sock,
        tcp_nodelay=cfg.tcp_nodelay,
        so_keepalive=True,
        sndbuf_bytes=cfg.sndbuf_bytes,
        rcvbuf_bytes=cfg.rcvbuf_bytes,
    )
    return reader, writer


async def _close_conn(writer: Optional[asyncio.StreamWriter]) -> None:
    if writer is None:
        return
    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass


async def _run_slow_client(cfg: LoadConfig, delay_before_start: float) -> None:
    """Isolated-lab slow client holding a connection with incomplete frame bytes."""
    await asyncio.sleep(delay_before_start)
    writer = None
    try:
        _, writer = await asyncio.wait_for(asyncio.open_connection(cfg.host, cfg.port), timeout=5.0)
        # Send only 2 bytes of the 4-byte length header and hold the connection open
        writer.write(struct.pack("!H", 100))
        await writer.drain()
        await asyncio.sleep(cfg.slow_hold_sec)
    except Exception:
        pass
    finally:
        await _close_conn(writer)


async def _simulate_student(
    idx: int,
    cfg: LoadConfig,
    stats: _StatsCollector,
    submit_gate: asyncio.Event,
    submit_ready_counter: List[int],
    all_ready_event: asyncio.Event,
) -> None:
    rng = random.Random(cfg.seed * 10000 + idx)
    profile = assign_profile(idx, cfg.clients, cfg.heterogeneous)
    student_id = f"{cfg.student_prefix}_{cfg.seed}_{idx:04d}"
    seq = 0
    token = ""
    client_lats: List[float] = []
    reader: Optional[asyncio.StreamReader] = None
    writer: Optional[asyncio.StreamWriter] = None

    async def send_with_retry(msg_fn, req_type: str) -> Optional[Dict[str, Any]]:
        nonlocal reader, writer, seq
        seq += 1
        msg = msg_fn(seq)
        for attempt in range(cfg.max_retries + 1):
            stats.total_requests += 1
            t0 = time.perf_counter()
            # Emulate network path RTT & loss for heterogeneous Windows profiles
            rtt_delay = sample_rtt_delay_sec(profile, rng)
            if rtt_delay > 0:
                await asyncio.sleep(rtt_delay)
            if profile.loss_prob > 0 and rng.random() < profile.loss_prob and attempt < cfg.max_retries:
                stats.failed_requests += 1
                stats.error_counts["EMULATED_LOSS"] += 1
                await asyncio.sleep(0.05 * (2 ** attempt) + rng.uniform(0.0, 0.05))
                continue

            try:
                if reader is None or writer is None:
                    reader, writer = await _open_conn(cfg, stats)

                await async_send_frame(writer, msg)
                resp = await async_recv_frame(reader, read_timeout=cfg.request_timeout_sec)
                lat_ms = (time.perf_counter() - t0) * 1000.0

                if not cfg.persistent:
                    await _close_conn(writer)
                    reader, writer = None, None

                if resp.get("type") == "ACK" and resp.get("status") == "OK":
                    stats.successful_requests += 1
                    stats.all_lat_ms.append(lat_ms)
                    stats.by_type_ms[req_type].append(lat_ms)
                    stats.by_group_ms[profile.name].append(lat_ms)
                    client_lats.append(lat_ms)
                    return resp

                code = resp.get("code", "SERVER_ERROR")
                stats.failed_requests += 1
                stats.error_counts[code] += 1
                if code in ("SERVER_OVERLOADED", "SESSION_RATE_LIMIT", "IP_PRELOGIN_RATE_LIMIT") and attempt < cfg.max_retries:
                    await asyncio.sleep(0.05 * (2 ** attempt) + rng.uniform(0.0, 0.05))
                    continue
                return resp
            except Exception as exc:
                lat_ms = (time.perf_counter() - t0) * 1000.0
                stats.failed_requests += 1
                err_name = type(exc).__name__
                stats.error_counts[err_name] += 1
                if reader is None:
                    stats.connect_failures += 1
                await _close_conn(writer)
                reader, writer = None, None
                if attempt < cfg.max_retries:
                    stats.reconnects += 1
                    await asyncio.sleep(0.05 * (2 ** attempt) + rng.uniform(0.0, 0.05))
                    if token and req_type != "LOGIN":
                        # Attempt RESUME before retrying request
                        try:
                            reader, writer = await _open_conn(cfg, stats)
                            seq += 1
                            await async_send_frame(writer, make_resume(token, seq=seq, student_id=student_id))
                            r_resp = await async_recv_frame(reader, read_timeout=cfg.request_timeout_sec)
                            if r_resp.get("status") == "OK":
                                msg["seq"] = msg["seq"]  # keep idempotent original seq for SAVE/SUBMIT
                        except Exception:
                            await _close_conn(writer)
                            reader, writer = None, None
                    continue
                return None
        return None

    try:
        # 1. Start-of-exam arrival burst
        if cfg.login_burst_sec > 0:
            await asyncio.sleep(rng.uniform(0.0, cfg.login_burst_sec))

        login_resp = await send_with_retry(
            lambda s: make_login(student_id=student_id, seq=s),
            "LOGIN",
        )
        if not login_resp or login_resp.get("status") != "OK":
            return
        token = login_resp["session_token"]

        # 2. Fetch question paper
        await send_with_retry(lambda s: make_get_paper(token, seq=s), "GET_PAPER")

        # 3. Steady-state auto-saves, heartbeats, and random disconnects
        disc_p = cfg.disconnect_prob if cfg.disconnect_prob > 0 else (profile.disconnect_prob if cfg.heterogeneous else 0.0)
        for q_idx in range(1, cfg.saves_per_client + 1):
            if cfg.save_interval_sec > 0:
                await asyncio.sleep(rng.uniform(0.5 * cfg.save_interval_sec, 1.2 * cfg.save_interval_sec))

            if disc_p > 0 and rng.random() < disc_p and cfg.persistent:
                await _close_conn(writer)
                reader, writer = None, None
                stats.reconnects += 1
                await asyncio.sleep(rng.uniform(0.05, 0.25))
                res_resp = await send_with_retry(
                    lambda s: make_resume(token, seq=s, student_id=student_id),
                    "RESUME",
                )
                if not res_resp or res_resp.get("status") != "OK":
                    return

            qid = f"Q{((q_idx - 1) % 5) + 1}"
            ans = rng.choice(["A", "B", "C", "D"])
            save_resp = await send_with_retry(
                lambda s, q=qid, a=ans: make_save(token, seq=s, question_id=q, answer=a),
                "SAVE",
            )
            if save_resp and save_resp.get("status") == "OK":
                stats.acked_saves[(student_id, qid)] = ans

            if cfg.heartbeat_enabled and (q_idx % 2 == 1):
                await send_with_retry(lambda s: make_heartbeat(token, seq=s), "HEARTBEAT")

        # 4. Deadline submission spike
        if cfg.submit_enabled:
            submit_ready_counter[0] += 1
            if submit_ready_counter[0] >= cfg.clients:
                all_ready_event.set()
            await submit_gate.wait()
            if cfg.submit_burst_sec > 0:
                await asyncio.sleep(rng.uniform(0.0, cfg.submit_burst_sec))
            sub_resp = await send_with_retry(lambda s: make_submit(token, seq=s), "SUBMIT")
            if sub_resp and sub_resp.get("status") == "OK":
                stats.acked_submits += 1
    finally:
        await _close_conn(writer)
        if client_lats:
            stats.per_client_mean_ms.append(sum(client_lats) / len(client_lats))


async def run_load_test(cfg: LoadConfig) -> LoadResult:
    """Execute a complete multi-client simulation and return aggregated LoadResult."""
    stats = _StatsCollector()
    submit_gate = asyncio.Event()
    all_ready_event = asyncio.Event()
    submit_ready_counter = [0]

    t_start = time.perf_counter()

    tasks = [
        asyncio.create_task(
            _simulate_student(i, cfg, stats, submit_gate, submit_ready_counter, all_ready_event)
        )
        for i in range(cfg.clients)
    ]

    if cfg.slow_clients > 0:
        for s_idx in range(cfg.slow_clients):
            tasks.append(asyncio.create_task(_run_slow_client(cfg, delay_before_start=s_idx * 0.01)))

    if cfg.submit_enabled:
        # Wait until ready or timeout (in case some logins failed) so submit gate always opens
        max_wait = cfg.login_burst_sec + max(1.0, cfg.saves_per_client * cfg.save_interval_sec * 1.5) + 10.0
        try:
            await asyncio.wait_for(all_ready_event.wait(), timeout=max_wait)
        except asyncio.TimeoutError:
            pass
        submit_gate.set()

    await asyncio.gather(*tasks, return_exceptions=True)
    duration = max(0.001, time.perf_counter() - t_start)

    fairness = jains_fairness_index([1000.0 / max(0.1, m) for m in stats.per_client_mean_ms])
    return LoadResult(
        clients=cfg.clients,
        seed=cfg.seed,
        duration_sec=duration,
        total_requests=stats.total_requests,
        successful_requests=stats.successful_requests,
        failed_requests=stats.failed_requests,
        connect_failures=stats.connect_failures,
        reconnects=stats.reconnects,
        acked_saves=stats.acked_saves,
        acked_submits=stats.acked_submits,
        connect_latency=summarize_latencies(stats.connect_lat_ms),
        request_latency=summarize_latencies(stats.all_lat_ms),
        by_type_latency={k: summarize_latencies(v) for k, v in stats.by_type_ms.items()},
        by_group_latency={k: summarize_latencies(v) for k, v in stats.by_group_ms.items()},
        error_counts=dict(stats.error_counts),
        jains_fairness=fairness,
        throughput_rps=stats.successful_requests / duration,
    )
