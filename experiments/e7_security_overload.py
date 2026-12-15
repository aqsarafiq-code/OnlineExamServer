"""E7: Defensive overload & NAT-aware limit evaluation (isolated localhost lab only)."""

import argparse
import asyncio
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from experiments.common import ManagedServer, format_ci, save_experiment_outputs
from loadgen.simulator import LoadConfig, run_load_test
from metrics import mean_and_ci95


def run_e7(reps: int = 5, quick: bool = False) -> None:
    legit_clients = 60 if quick else 100
    slow_clients = 40 if quick else 80
    rows = []

    print("=== E7: Defensive Overload & NAT-Aware Limits (Isolated 127.0.0.1 Lab Only) ===")
    print("Note: Raw SYN flood + `net.ipv4.tcp_syncookies` tests require an isolated Linux")
    print("Mininet/Docker lab (RFC 4987) and must NEVER be executed on a live network.")
    print("On Windows localhost, we evaluate (1) slow-client handshake eviction and")
    print("(2) strict per-IP vs NAT-aware per-session rate limits under shared-IP load.\n")

    scenarios = [
        (
            "naive_strict_ip_limit",
            ["--max-conn-per-ip", "10", "--handshake-timeout", "30", "--read-timeout", "30"],
        ),
        (
            "nat_aware_hardened",
            [
                "--max-conn-per-ip",
                "500",
                "--prelogin-rate",
                "300",
                "--session-rate",
                "20",
                "--handshake-timeout",
                "1.5",
                "--read-timeout",
                "1.5",
            ],
        ),
    ]

    for label, extra_args in scenarios:
        succ_pcts, p95s, conn_fails, timeouts_list = [], [], [], []
        for r in range(reps):
            srv = ManagedServer(mode="async", extra_args=extra_args, work_tag=f"e7_{label}_r{r}")
            try:
                srv.start()
                cfg = LoadConfig(
                    host="127.0.0.1",
                    port=srv.port,
                    clients=legit_clients,
                    seed=700 + r,
                    login_burst_sec=1.0,
                    saves_per_client=2,
                    save_interval_sec=0.2,
                    submit_burst_sec=0.5,
                    slow_clients=slow_clients,
                    slow_hold_sec=3.0,
                    max_retries=1,
                )
                res = asyncio.run(run_load_test(cfg))
            finally:
                srv_summary = srv.stop()
                srv.cleanup()

            succ_pct = (res.acked_submits / max(1, legit_clients)) * 100.0
            succ_pcts.append(succ_pct)
            p95s.append(res.request_latency["p95_ms"])
            conn_fails.append(res.connect_failures)
            timeouts_list.append(int(srv_summary.get("timeouts", 0)))

        row = {
            "defense_profile": label,
            "legit_nat_clients": legit_clients,
            "slow_clients": slow_clients,
            "reps": reps,
            "legit_completion_pct": round(mean_and_ci95(succ_pcts)[0], 2),
            "legit_p95_ms": round(mean_and_ci95(p95s)[0], 3),
            "connect_failures": round(mean_and_ci95(conn_fails)[0], 2),
            "server_evicted_timeouts": round(mean_and_ci95(timeouts_list)[0], 1),
        }
        rows.append(row)
        print(
            f"[{label:22s}] legit_completion={format_ci(succ_pcts, '%')}, "
            f"p95={format_ci(p95s, 'ms')}, conn_fail={row['connect_failures']}, "
            f"evicted_slow_clients={row['server_evicted_timeouts']}"
        )

    paths = save_experiment_outputs("e7_security_overload", rows, {"reps": reps, "quick": quick})
    print(f"\nSaved E7 results to:\n  JSON: {paths['json']}\n  CSV : {paths['csv']}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Run Experiment E7: Defensive Security & Overload")
    p.add_argument("--reps", type=int, default=5, help="Repetitions per configuration")
    p.add_argument("--quick", action="store_true", help="Fast demo mode (1 rep)")
    args = p.parse_args()
    run_e7(reps=1 if args.quick and args.reps == 5 else args.reps, quick=args.quick)
