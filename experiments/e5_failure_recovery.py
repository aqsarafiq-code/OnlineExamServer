"""E5: Client disconnect/reconnect and abrupt server crash + restart recovery."""

import argparse
import asyncio
import sqlite3
import sys
import time
from pathlib import Path
from typing import Dict, Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from client import ExamClient
from experiments.common import ManagedServer, format_ci, save_experiment_outputs
from loadgen.simulator import LoadConfig, run_load_test
from metrics import mean_and_ci95


def _verify_sqlite_answers(db_path: Path, expected: Dict[Tuple[str, str], str]) -> Tuple[int, int]:
    """Check SQLite for any lost ACKed answers or duplicate primary keys."""
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute("SELECT student_id, question_id, answer FROM answers").fetchall()
        dup_rows = conn.execute(
            "SELECT student_id, question_id, COUNT(*) FROM answers GROUP BY student_id, question_id HAVING COUNT(*) > 1"
        ).fetchall()
    finally:
        conn.close()

    stored = {(r[0], r[1]): r[2] for r in rows}
    lost = 0
    for key, val in expected.items():
        if stored.get(key) != val:
            lost += 1
    return lost, len(dup_rows)


def run_e5(reps: int = 5, quick: bool = False) -> None:
    n_clients = 100 if quick else 300
    rows = []
    print("=== E5: Failure and Recovery (5% Disconnects + Server Crash & Restart) ===")

    # Part A: 5% random mid-exam disconnects & RESUME
    lost_a, dup_a, rec_a, lat_a = [], [], [], []
    for r in range(reps):
        srv = ManagedServer(mode="async", work_tag=f"e5_disc_r{r}")
        try:
            srv.start()
            cfg = LoadConfig(
                host="127.0.0.1",
                port=srv.port,
                clients=n_clients,
                seed=500 + r,
                login_burst_sec=1.5,
                saves_per_client=3,
                save_interval_sec=0.3,
                disconnect_prob=0.05,
                submit_burst_sec=1.0,
            )
            res = asyncio.run(run_load_test(cfg))
        finally:
            srv.stop()

        lost, dups = _verify_sqlite_answers(srv.db_path, res.acked_saves)
        srv.cleanup()
        lost_a.append(lost)
        dup_a.append(dups)
        rec_a.append(res.reconnects)
        lat_a.append(res.request_latency["p95_ms"])

    rows.append(
        {
            "scenario": "5pct_client_disconnect_resume",
            "clients": n_clients,
            "reps": reps,
            "lost_acked_answers": sum(lost_a),
            "duplicate_answers": sum(dup_a),
            "avg_reconnects": round(mean_and_ci95(rec_a)[0], 1),
            "p95_ms": round(mean_and_ci95(lat_a)[0], 3),
            "recovery_time_ms": 0.0,
        }
    )
    print(
        f"[5% disconnect/resume] lost={sum(lost_a)}, duplicates={sum(dup_a)}, "
        f"reconnects={format_ci(rec_a)}, p95={format_ci(lat_a, 'ms')}"
    )

    # Part B: Abrupt server crash mid-exam + restart + client RESUME storm
    lost_b, dup_b, rec_time_b = [], [], []
    crash_clients = 30 if quick else 60
    for r in range(reps):
        srv = ManagedServer(mode="async", work_tag=f"e5_crash_r{r}")
        srv2 = None
        clients = []
        expected_pre_crash: Dict[Tuple[str, str], str] = {}
        try:
            srv.start()
            for i in range(crash_clients):
                c = ExamClient(host="127.0.0.1", port=srv.port, student_id=f"CRASH_{r}_{i:03d}")
                c.connect()
                c.login()
                ack1 = c.save("Q1", "A")
                if ack1.get("status") == "OK":
                    expected_pre_crash[(c.student_id, "Q1")] = "A"
                clients.append(c)

            # Abruptly kill server process mid-exam
            srv.kill_abruptly()
            t_crash = time.perf_counter()

            # Restart server on same port and same SQLite WAL database
            srv2 = ManagedServer(
                mode="async",
                port=srv.port,
                work_tag=f"e5_crash_r{r}",
                clean_db=False,
            )
            srv2.start()

            # All clients resume using exponential backoff + jitter and save Q2 + submit
            for c in clients:
                c.close()
                res_ack = c.resume_with_backoff()
                assert res_ack.get("saved_questions", {}).get("Q1") == "A", "Pre-crash ACKed answer missing on RESUME!"
                ack2 = c.save("Q2", "C")
                if ack2.get("status") == "OK":
                    expected_pre_crash[(c.student_id, "Q2")] = "C"
                c.submit()
                c.close()

            recovery_ms = (time.perf_counter() - t_crash) * 1000.0
            rec_time_b.append(recovery_ms)
        finally:
            for c in clients:
                c.close()
            if srv2 is not None:
                try:
                    srv2.stop()
                except Exception:
                    pass

        lost, dups = _verify_sqlite_answers(srv.db_path, expected_pre_crash)
        srv.cleanup()
        lost_b.append(lost)
        dup_b.append(dups)

    rows.append(
        {
            "scenario": "server_crash_restart_resume",
            "clients": crash_clients,
            "reps": reps,
            "lost_acked_answers": sum(lost_b),
            "duplicate_answers": sum(dup_b),
            "avg_reconnects": crash_clients,
            "p95_ms": 0.0,
            "recovery_time_ms": round(mean_and_ci95(rec_time_b)[0], 2),
        }
    )
    print(
        f"[server crash & restart] lost={sum(lost_b)}, duplicates={sum(dup_b)}, "
        f"recovery_time={format_ci(rec_time_b, 'ms')}"
    )

    paths = save_experiment_outputs("e5_failure_recovery", rows, {"reps": reps, "quick": quick})
    print(f"\nSaved E5 results to:\n  JSON: {paths['json']}\n  CSV : {paths['csv']}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Run Experiment E5: Failure and Recovery")
    p.add_argument("--reps", type=int, default=5, help="Repetitions per configuration")
    p.add_argument("--quick", action="store_true", help="Fast demo mode (1 rep)")
    args = p.parse_args()
    run_e5(reps=1 if args.quick and args.reps == 5 else args.reps, quick=args.quick)
