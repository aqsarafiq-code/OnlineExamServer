"""Command-line runner for the Online Exam Load Generator."""

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path

# Allow running as `python loadgen/runner.py` as well as `python -m loadgen.runner`
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from loadgen.simulator import LoadConfig, run_load_test


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Simulate 100-2000+ concurrent online exam students")
    p.add_argument("--host", default="127.0.0.1", help="Target exam server IP")
    p.add_argument("--port", type=int, default=9000, help="Target exam server port")
    p.add_argument("--clients", type=int, default=100, help="Number of simulated students (e.g. 100, 500, 1000, 2000)")
    p.add_argument("--seed", type=int, default=42, help="Random seed")
    p.add_argument("--login-burst", type=float, default=5.0, help="Login arrival burst window in seconds")
    p.add_argument("--saves", type=int, default=2, help="Number of SAVE operations per student")
    p.add_argument("--save-interval", type=float, default=1.0, help="Mean interval between auto-saves in seconds (30s for full exam)")
    p.add_argument("--submit-burst", type=float, default=2.0, help="Deadline SUBMIT burst window in seconds")
    p.add_argument("--disconnect-prob", type=float, default=0.05, help="Probability of random mid-exam disconnect")
    p.add_argument("--heterogeneous", action="store_true", help="Enable campus/hostel/mobile network profiles")
    p.add_argument("--per-request", dest="persistent", action="store_false", default=True, help="Use one TCP connection per request")
    p.add_argument("--no-nodelay", dest="nodelay", action="store_false", default=True, help="Disable TCP_NODELAY")
    p.add_argument("--timeout", type=float, default=15.0, help="Per-request timeout in seconds")
    p.add_argument("--out", default="", help="Optional JSON output file path")
    return p


def main() -> None:
    args = build_parser().parse_args()
    cfg = LoadConfig(
        host=args.host,
        port=args.port,
        clients=args.clients,
        seed=args.seed,
        login_burst_sec=args.login_burst,
        saves_per_client=args.saves,
        save_interval_sec=args.save_interval,
        submit_burst_sec=args.submit_burst,
        disconnect_prob=args.disconnect_prob,
        heterogeneous=args.heterogeneous,
        persistent=args.persistent,
        tcp_nodelay=args.nodelay,
        request_timeout_sec=args.timeout,
    )
    print(f"Starting load test: clients={cfg.clients}, host={cfg.host}:{cfg.port}, persistent={cfg.persistent}")
    result = asyncio.run(run_load_test(cfg))
    summary = result.to_summary_dict()
    print(json.dumps(summary, indent=2))

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(f"Saved report to {out_path}")
    else:
        default_out = ROOT_DIR / "logs" / f"loadgen_{cfg.clients}_{time.strftime('%Y%m%d_%H%M%S')}.json"
        default_out.parent.mkdir(parents=True, exist_ok=True)
        default_out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(f"Saved report to {default_out}")


if __name__ == "__main__":
    main()
