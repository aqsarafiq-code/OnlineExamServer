"""E2: Start-of-exam login burst varying burst duration and listen() backlog."""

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


def run_e2(reps: int = 5, quick: bool = False) -> None:
    n_clients = 300 if quick else 2000
    burst_windows = [2.0, 5.0] if quick else [10.0, 60.0]
    backlogs = [16, 512]
    rows = []

    print("=== E2: Start-of-Exam Login Burst ===")
    if sys.platform == "win32":
        print("Note (Windows): `listen(backlog)` is applied on the server socket; Windows manages")
        print("SYN/accept queues internally. Linux `net.core.somaxconn`, `tcp_max_syn_backlog`, and")
        print("`nstat -az TcpExtListenOverflows TcpExtListenDrops` require a Linux kernel.\n")

    for backlog in backlogs:
        for burst_sec in burst_windows:
            setup_means, setup_p95s, setup_maxs, login_p95s, conn_fails = [], [], [], [], []
            last_tcp_states = {}

            for r in range(reps):
                srv = ManagedServer(
                    mode="async",
                    extra_args=["--backlog", str(backlog)],
                    work_tag=f"e2_b{backlog}_t{int(burst_sec)}_r{r}",
                )
                try:
                    srv.start()
                    cfg = LoadConfig(
                        host="127.0.0.1",
                        port=srv.port,
                        clients=n_clients,
                        seed=200 + r,
                        login_burst_sec=burst_sec,
                        saves_per_client=0,
                        heartbeat_enabled=False,
                        submit_enabled=False,
                    )
                    res = asyncio.run(run_load_test(cfg))
                    last_tcp_states = count_tcp_states(srv.port)
                finally:
                    srv.stop()
                    srv.cleanup()

                setup_means.append(res.connect_latency["mean_ms"])
                setup_p95s.append(res.connect_latency["p95_ms"])
                setup_maxs.append(res.connect_latency["max_ms"])
                login_lat = res.by_type_latency.get("LOGIN", res.request_latency)
                login_p95s.append(login_lat["p95_ms"])
                conn_fails.append(res.connect_failures)

            row = {
                "clients": n_clients,
                "backlog": backlog,
                "burst_sec": burst_sec,
                "reps": reps,
                "setup_mean_ms": round(mean_and_ci95(setup_means)[0], 3),
                "setup_mean_ci95": round(mean_and_ci95(setup_means)[1], 3),
                "setup_p95_ms": round(mean_and_ci95(setup_p95s)[0], 3),
                "setup_max_ms": round(mean_and_ci95(setup_maxs)[0], 3),
                "login_p95_ms": round(mean_and_ci95(login_p95s)[0], 3),
                "connect_failures": round(mean_and_ci95(conn_fails)[0], 2),
                "tcp_states_sample": str(last_tcp_states),
            }
            rows.append(row)
            print(
                f"[backlog={backlog:3d} | burst={burst_sec:4.1f}s | {n_clients} logins] "
                f"setup_mean={format_ci(setup_means, 'ms')}, setup_p95={format_ci(setup_p95s, 'ms')}, "
                f"login_p95={format_ci(login_p95s, 'ms')}, conn_fail={row['connect_failures']}"
            )

    paths = save_experiment_outputs("e2_login_burst", rows, {"reps": reps, "quick": quick})
    print(f"\nSaved E2 results to:\n  JSON: {paths['json']}\n  CSV : {paths['csv']}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Run Experiment E2: Start-of-Exam Login Burst")
    p.add_argument("--reps", type=int, default=5, help="Repetitions per configuration")
    p.add_argument("--quick", action="store_true", help="Fast demo mode (300 clients, 1 rep)")
    args = p.parse_args()
    run_e2(reps=1 if args.quick and args.reps == 5 else args.reps, quick=args.quick)
