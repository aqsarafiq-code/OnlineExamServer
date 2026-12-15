"""E6: Heterogeneous client network groups (campus, hostel, mobile) and dead-peer detection."""

import argparse
import asyncio
import socket
import sys
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from experiments.common import ManagedServer, format_ci, save_experiment_outputs
from loadgen.simulator import LoadConfig, run_load_test
from metrics import mean_and_ci95


def _measure_idle_eviction_ms(port: int, idle_timeout_sec: float) -> float:
    """Measure how quickly the server evicts an unresponsive half-open/idle client."""
    t0 = time.perf_counter()
    s = socket.create_connection(("127.0.0.1", port), timeout=idle_timeout_sec + 5.0)
    try:
        # Send LOGIN so connection enters steady-state idle timer, then go silent
        from protocol import make_login, recv_frame, send_frame

        send_frame(s, make_login("SILENT_PEER", seq=1))
        recv_frame(s)
        # Wait for server idle timeout to close the socket
        while True:
            chunk = s.recv(1024)
            if not chunk:
                break
    except (OSError, EOFError):
        pass
    finally:
        s.close()
    return (time.perf_counter() - t0) * 1000.0


def run_e6(reps: int = 5, quick: bool = False) -> None:
    n_clients = 100 if quick else 300
    rows = []

    print("=== E6: Heterogeneous Clients & Dead-Peer Detection ===")
    if sys.platform == "win32":
        print("Note (Windows): Per-group RTT (2ms/15ms/60ms), jitter, and loss (0%/0.1%/2%) are")
        print("software-emulated in loadgen/profiles.py. On Linux, use Mininet/Docker with `tc qdisc netem`.\n")

    campus_p95, hostel_p95, mobile_p95, fairness_list, evict_ms_list = [], [], [], [], []
    idle_timeout = 2.0

    for r in range(reps):
        srv = ManagedServer(
            mode="async",
            extra_args=["--idle-timeout", str(idle_timeout)],
            work_tag=f"e6_r{r}",
        )
        try:
            srv.start()
            cfg = LoadConfig(
                host="127.0.0.1",
                port=srv.port,
                clients=n_clients,
                seed=600 + r,
                login_burst_sec=1.5,
                saves_per_client=2,
                save_interval_sec=0.3,
                heterogeneous=True,
                submit_burst_sec=1.0,
            )
            res = asyncio.run(run_load_test(cfg))
            evict_ms = _measure_idle_eviction_ms(srv.port, idle_timeout)
        finally:
            srv.stop()
            srv.cleanup()

        grp = res.by_group_latency
        campus_p95.append(grp.get("campus_lab", {}).get("p95_ms", 0.0))
        hostel_p95.append(grp.get("hostel_broadband", {}).get("p95_ms", 0.0))
        mobile_p95.append(grp.get("mobile_data", {}).get("p95_ms", 0.0))
        fairness_list.append(res.jains_fairness)
        evict_ms_list.append(evict_ms)

    for grp_name, vals in [("campus_lab", campus_p95), ("hostel_broadband", hostel_p95), ("mobile_data", mobile_p95)]:
        m, ci = mean_and_ci95(vals)
        rows.append(
            {
                "group": grp_name,
                "clients_total": n_clients,
                "reps": reps,
                "p95_ms": round(m, 3),
                "p95_ci95": round(ci, 3),
                "overall_jains_fairness": round(mean_and_ci95(fairness_list)[0], 4),
                "dead_peer_eviction_ms": round(mean_and_ci95(evict_ms_list)[0], 1),
            }
        )
        print(f"[{grp_name:18s}] p95={format_ci(vals, 'ms')}")

    print(
        f"Overall Jain's fairness={mean_and_ci95(fairness_list)[0]:.4f}, "
        f"idle-timeout eviction={format_ci(evict_ms_list, 'ms')} (configured={idle_timeout*1000:.0f}ms)"
    )

    paths = save_experiment_outputs("e6_heterogeneous", rows, {"reps": reps, "quick": quick})
    print(f"\nSaved E6 results to:\n  JSON: {paths['json']}\n  CSV : {paths['csv']}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Run Experiment E6: Heterogeneous Clients")
    p.add_argument("--reps", type=int, default=5, help="Repetitions per configuration")
    p.add_argument("--quick", action="store_true", help="Fast demo mode (100 clients, 1 rep)")
    args = p.parse_args()
    run_e6(reps=1 if args.quick and args.reps == 5 else args.reps, quick=args.quick)
