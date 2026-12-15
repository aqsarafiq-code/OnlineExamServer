"""E8: TCP socket tuning comparison (TCP_NODELAY and SO_SNDBUF / SO_RCVBUF)."""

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


def run_e8(reps: int = 5, quick: bool = False) -> None:
    n_clients = 150 if quick else 500
    configs = [
        ("nagle_on_default_buf", False, 0, 0),
        ("nodelay_on_default_buf", True, 0, 0),
        ("nodelay_on_8kb_buf", True, 8192, 8192),
        ("nodelay_on_64kb_buf", True, 65536, 65536),
    ]
    rows = []

    print("=== E8: TCP Tuning Comparison ===")
    if sys.platform == "win32":
        print("Note (Windows): Evaluates TCP_NODELAY and SO_SNDBUF/SO_RCVBUF.")
        print("Congestion-control algorithm selection (`TCP_CONGESTION` cubic vs bbr) is")
        print("Linux-specific (`sysctl net.ipv4.tcp_congestion_control=bbr` + `ss -ti`).\n")

    for label, nodelay, sndbuf, rcvbuf in configs:
        save_p95s, paper_p95s, fairness_list, tputs = [], [], [], []
        extra = []
        if not nodelay:
            extra.append("--no-nodelay")
        if sndbuf > 0:
            extra.extend(["--sndbuf", str(sndbuf)])
        if rcvbuf > 0:
            extra.extend(["--rcvbuf", str(rcvbuf)])

        for r in range(reps):
            srv = ManagedServer(mode="async", extra_args=extra, work_tag=f"e8_{label}_r{r}")
            try:
                srv.start()
                cfg = LoadConfig(
                    host="127.0.0.1",
                    port=srv.port,
                    clients=n_clients,
                    seed=800 + r,
                    login_burst_sec=1.5,
                    saves_per_client=3,
                    save_interval_sec=0.1,
                    submit_burst_sec=1.0,
                    tcp_nodelay=nodelay,
                    sndbuf_bytes=sndbuf,
                    rcvbuf_bytes=rcvbuf,
                )
                res = asyncio.run(run_load_test(cfg))
            finally:
                srv.stop()
                srv.cleanup()

            save_lat = res.by_type_latency.get("SAVE", res.request_latency)
            paper_lat = res.by_type_latency.get("GET_PAPER", res.request_latency)
            save_p95s.append(save_lat["p95_ms"])
            paper_p95s.append(paper_lat["p95_ms"])
            fairness_list.append(res.jains_fairness)
            tputs.append(res.throughput_rps)

        row = {
            "profile": label,
            "tcp_nodelay": nodelay,
            "sndbuf": sndbuf,
            "rcvbuf": rcvbuf,
            "clients": n_clients,
            "reps": reps,
            "save_p95_ms": round(mean_and_ci95(save_p95s)[0], 3),
            "save_p95_ci95": round(mean_and_ci95(save_p95s)[1], 3),
            "paper_p95_ms": round(mean_and_ci95(paper_p95s)[0], 3),
            "jains_fairness": round(mean_and_ci95(fairness_list)[0], 4),
            "throughput_rps": round(mean_and_ci95(tputs)[0], 2),
        }
        rows.append(row)
        print(
            f"[{label:24s}] save_p95={format_ci(save_p95s, 'ms')}, "
            f"paper_p95={format_ci(paper_p95s, 'ms')}, "
            f"fairness={row['jains_fairness']:.4f}, tput={row['throughput_rps']:.1f} rps"
        )

    paths = save_experiment_outputs("e8_tcp_tuning", rows, {"reps": reps, "quick": quick})
    print(f"\nSaved E8 results to:\n  JSON: {paths['json']}\n  CSV : {paths['csv']}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Run Experiment E8: TCP Tuning Comparison")
    p.add_argument("--reps", type=int, default=5, help="Repetitions per configuration")
    p.add_argument("--quick", action="store_true", help="Fast demo mode (150 clients, 1 rep)")
    args = p.parse_args()
    run_e8(reps=1 if args.quick and args.reps == 5 else args.reps, quick=args.quick)
