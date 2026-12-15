"""E3: Deadline submission spike comparing flush policy and TCP_NODELAY."""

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


def run_e3(reps: int = 5, quick: bool = False) -> None:
    n_clients = 300 if quick else 2000
    submit_window = 2.0 if quick else 5.0
    configs = [
        ("per_save", True),
        ("group_commit", True),
        ("per_save", False),
        ("group_commit", False),
    ]
    rows = []

    print("=== E3: Deadline Submission Spike ===")
    for flush_policy, nodelay in configs:
        sub_means, sub_p95s, sub_p99s, fairness_list, acked_list = [], [], [], [], []
        extra = ["--flush-policy", flush_policy]
        if not nodelay:
            extra.append("--no-nodelay")

        for r in range(reps):
            srv = ManagedServer(
                mode="async",
                extra_args=extra,
                work_tag=f"e3_{flush_policy}_nd{int(nodelay)}_r{r}",
            )
            try:
                srv.start()
                cfg = LoadConfig(
                    host="127.0.0.1",
                    port=srv.port,
                    clients=n_clients,
                    seed=300 + r,
                    login_burst_sec=1.5 if quick else 5.0,
                    saves_per_client=1,
                    save_interval_sec=0.2,
                    heartbeat_enabled=False,
                    submit_enabled=True,
                    submit_burst_sec=submit_window,
                    tcp_nodelay=nodelay,
                )
                res = asyncio.run(run_load_test(cfg))
            finally:
                srv.stop()
                srv.cleanup()

            sub_lat = res.by_type_latency.get("SUBMIT", res.request_latency)
            sub_means.append(sub_lat["mean_ms"])
            sub_p95s.append(sub_lat["p95_ms"])
            sub_p99s.append(sub_lat["p99_ms"])
            fairness_list.append(res.jains_fairness)
            acked_list.append(res.acked_submits)

        row = {
            "clients": n_clients,
            "flush_policy": flush_policy,
            "tcp_nodelay": nodelay,
            "reps": reps,
            "submit_mean_ms": round(mean_and_ci95(sub_means)[0], 3),
            "submit_mean_ci95": round(mean_and_ci95(sub_means)[1], 3),
            "submit_p95_ms": round(mean_and_ci95(sub_p95s)[0], 3),
            "submit_p99_ms": round(mean_and_ci95(sub_p99s)[0], 3),
            "jains_fairness": round(mean_and_ci95(fairness_list)[0], 4),
            "acked_submits_avg": round(mean_and_ci95(acked_list)[0], 1),
        }
        rows.append(row)
        print(
            f"[flush={flush_policy:12s} | nodelay={str(nodelay):5s}] "
            f"submit_mean={format_ci(sub_means, 'ms')}, p95={format_ci(sub_p95s, 'ms')}, "
            f"fairness={row['jains_fairness']:.4f}, acked={row['acked_submits_avg']}/{n_clients}"
        )

    paths = save_experiment_outputs("e3_deadline_spike", rows, {"reps": reps, "quick": quick})
    print(f"\nSaved E3 results to:\n  JSON: {paths['json']}\n  CSV : {paths['csv']}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Run Experiment E3: Deadline Submission Spike")
    p.add_argument("--reps", type=int, default=5, help="Repetitions per configuration")
    p.add_argument("--quick", action="store_true", help="Fast demo mode (300 clients, 1 rep)")
    args = p.parse_args()
    run_e3(reps=1 if args.quick and args.reps == 5 else args.reps, quick=args.quick)
