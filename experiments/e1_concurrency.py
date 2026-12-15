"""E1: Concurrency model comparison (V1 threaded vs V3 asyncio)."""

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


def run_e1(reps: int = 5, quick: bool = False) -> None:
    client_counts = [100, 300] if quick else [100, 500, 1000, 2000]
    modes = ["threaded", "async"]
    rows = []

    print("=== E1: Concurrency Model Comparison (V1 threaded vs V3 async) ===")
    if sys.platform == "win32":
        print("Note (Windows): Measuring RSS memory, CPU time, and thread count via Win32 API.")
        print("Linux equivalent for open FDs: `ls /proc/<pid>/fd | wc -l` and `ulimit -n`.\n")

    for mode in modes:
        for n_clients in client_counts:
            lat_means, lat_p95s, lat_p99s = [], [], []
            tputs, err_rates, rss_list, cpu_list, threads_list = [], [], [], [], []

            for r in range(reps):
                srv = ManagedServer(mode=mode, work_tag=f"e1_{n_clients}_r{r}")
                try:
                    srv.start()
                    cfg = LoadConfig(
                        host="127.0.0.1",
                        port=srv.port,
                        clients=n_clients,
                        seed=100 + r,
                        login_burst_sec=max(1.0, n_clients / 250.0),
                        saves_per_client=2,
                        save_interval_sec=0.3 if quick else 0.5,
                        submit_burst_sec=max(0.5, n_clients / 500.0),
                    )
                    res = asyncio.run(run_load_test(cfg))
                finally:
                    summary = srv.stop()
                    srv.cleanup()

                lat = res.request_latency
                lat_means.append(lat["mean_ms"])
                lat_p95s.append(lat["p95_ms"])
                lat_p99s.append(lat["p99_ms"])
                tputs.append(res.throughput_rps)
                err_rates.append(res.failed_requests / max(1, res.total_requests) * 100.0)
                s_res = summary.get("resources", {})
                rss_list.append(float(s_res.get("rss_mb", 0.0)))
                cpu_list.append(float(s_res.get("cpu_sec", 0.0)))
                threads_list.append(float(s_res.get("threads", 0.0)))

            m_mean, ci_mean = mean_and_ci95(lat_means)
            m_p95, ci_p95 = mean_and_ci95(lat_p95s)
            m_tput, ci_tput = mean_and_ci95(tputs)
            m_err, _ = mean_and_ci95(err_rates)
            m_rss, _ = mean_and_ci95(rss_list)
            m_cpu, _ = mean_and_ci95(cpu_list)
            m_thr, _ = mean_and_ci95(threads_list)

            row = {
                "mode": mode,
                "clients": n_clients,
                "reps": reps,
                "mean_ms": round(m_mean, 3),
                "mean_ci95": round(ci_mean, 3),
                "p95_ms": round(m_p95, 3),
                "p95_ci95": round(ci_p95, 3),
                "p99_ms": round(mean_and_ci95(lat_p99s)[0], 3),
                "throughput_rps": round(m_tput, 2),
                "throughput_ci95": round(ci_tput, 2),
                "error_pct": round(m_err, 3),
                "server_rss_mb": round(m_rss, 2),
                "server_cpu_sec": round(m_cpu, 3),
                "server_threads": round(m_thr, 1),
            }
            rows.append(row)
            print(
                f"[{mode:8s} | {n_clients:4d} clients] "
                f"mean={format_ci(lat_means, 'ms')}, p95={format_ci(lat_p95s, 'ms')}, "
                f"tput={format_ci(tputs, ' rps')}, err={m_err:.2f}%, rss={m_rss:.1f}MB, threads={m_thr:.0f}"
            )

    paths = save_experiment_outputs("e1_concurrency", rows, {"reps": reps, "quick": quick})
    print(f"\nSaved E1 results to:\n  JSON: {paths['json']}\n  CSV : {paths['csv']}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Run Experiment E1: Concurrency Comparison")
    p.add_argument("--reps", type=int, default=5, help="Repetitions per configuration (default: 5)")
    p.add_argument("--quick", action="store_true", help="Fast viva demo mode (100 and 300 clients, 1 rep)")
    args = p.parse_args()
    run_e1(reps=1 if args.quick and args.reps == 5 else args.reps, quick=args.quick)
