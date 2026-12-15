"""E4: TIME_WAIT accumulation and connection reuse (persistent vs per-request)."""

import argparse
import asyncio
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from experiments.common import ManagedServer, count_tcp_states, format_ci, save_experiment_outputs
from loadgen.simulator import LoadConfig, run_load_test
from metrics import mean_and_ci95


def run_e4(reps: int = 5, quick: bool = False) -> None:
    n_clients = 150 if quick else 500
    saves_per_client = 4 if quick else 6
    scenarios = [
        ("persistent_client_closes", True, False),
        ("per_request_client_closes", False, False),
        ("persistent_server_closes", True, True),
    ]
    rows = []

    print("=== E4: TIME_WAIT and Connection Reuse ===")
    if sys.platform == "win32":
        print("Note (Windows): Measuring TIME_WAIT via `netstat -ano -p TCP`.")
        print("Windows default TcpTimedWaitDelay is 120s (range 30-300s). On Linux, TIME_WAIT is")
        print("fixed at 60s (2*MSL), and `net.ipv4.tcp_fin_timeout` affects FIN_WAIT_2, NOT TIME_WAIT.\n")

    for label, persistent, server_closes in scenarios:
        tw_counts, lat_means, conn_fails, tputs = [], [], [], []
        extra = ["--server-closes"] if server_closes else []

        for r in range(reps):
            srv = ManagedServer(mode="async", extra_args=extra, work_tag=f"e4_{label}_r{r}")
            try:
                srv.start()
                cfg = LoadConfig(
                    host="127.0.0.1",
                    port=srv.port,
                    clients=n_clients,
                    seed=400 + r,
                    login_burst_sec=1.0,
                    saves_per_client=saves_per_client,
                    save_interval_sec=0.05,
                    heartbeat_enabled=False,
                    submit_enabled=True,
                    submit_burst_sec=0.5,
                    persistent=persistent,
                )
                res = asyncio.run(run_load_test(cfg))
                states = count_tcp_states(srv.port)
            finally:
                srv.stop()
                srv.cleanup()

            tw = int(states.get("TIME_WAIT", 0))
            tw_counts.append(tw)
            lat_means.append(res.request_latency["mean_ms"])
            conn_fails.append(res.connect_failures)
            tputs.append(res.throughput_rps)

        row = {
            "scenario": label,
            "persistent": persistent,
            "server_closes": server_closes,
            "clients": n_clients,
            "reps": reps,
            "time_wait_sockets": round(mean_and_ci95(tw_counts)[0], 1),
            "time_wait_ci95": round(mean_and_ci95(tw_counts)[1], 1),
            "mean_ms": round(mean_and_ci95(lat_means)[0], 3),
            "connect_failures": round(mean_and_ci95(conn_fails)[0], 2),
            "throughput_rps": round(mean_and_ci95(tputs)[0], 2),
        }
        rows.append(row)
        print(
            f"[{label:26s}] TIME_WAIT={format_ci(tw_counts)}, "
            f"mean_lat={format_ci(lat_means, 'ms')}, tput={row['throughput_rps']:.1f} rps, "
            f"conn_fail={row['connect_failures']}"
        )

    paths = save_experiment_outputs("e4_time_wait", rows, {"reps": reps, "quick": quick})
    print(f"\nSaved E4 results to:\n  JSON: {paths['json']}\n  CSV : {paths['csv']}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Run Experiment E4: TIME_WAIT & Connection Reuse")
    p.add_argument("--reps", type=int, default=5, help="Repetitions per configuration")
    p.add_argument("--quick", action="store_true", help="Fast demo mode (150 clients, 1 rep)")
    args = p.parse_args()
    run_e4(reps=1 if args.quick and args.reps == 5 else args.reps, quick=args.quick)
