"""Shared utilities for running automated experiments E1 through E8."""

import csv
import glob
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from metrics import mean_and_ci95

LOGS_DIR = ROOT_DIR / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_for_port(host: str, port: int, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"Server on {host}:{port} did not become ready within {timeout}s")


def count_tcp_states(port: int) -> Dict[str, int]:
    """Count OS TCP socket states involving the given port (Windows netstat / Linux ss)."""
    counts: Counter = Counter()
    try:
        if sys.platform == "win32":
            out = subprocess.check_output(["netstat", "-ano", "-p", "TCP"], text=True, stderr=subprocess.DEVNULL)
            port_token = f":{port}"
            for line in out.splitlines():
                parts = line.split()
                if len(parts) >= 4 and parts[0] == "TCP" and (port_token in parts[1] or port_token in parts[2]):
                    counts[parts[3]] += 1
        else:
            out = subprocess.check_output(["ss", "-tan"], text=True, stderr=subprocess.DEVNULL)
            port_token = f":{port}"
            for line in out.splitlines()[1:]:
                parts = line.split()
                if len(parts) >= 5 and (port_token in parts[3] or port_token in parts[4]):
                    counts[parts[0]] += 1
    except Exception:
        pass
    return dict(counts)


class ManagedServer:
    """Starts and stops main.py in a subprocess with an isolated DB and log folder."""

    def __init__(
        self,
        mode: str = "async",
        port: Optional[int] = None,
        extra_args: Optional[List[str]] = None,
        work_tag: str = "exp",
        clean_db: bool = True,
    ) -> None:
        self.mode = mode
        self.port = port or find_free_port()
        self.extra_args = extra_args or []
        self.work_dir = LOGS_DIR / f"_tmp_{work_tag}_{self.mode}_{self.port}"
        if clean_db and self.work_dir.exists():
            shutil.rmtree(self.work_dir, ignore_errors=True)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.work_dir / "exam.db"
        self.log_dir = self.work_dir / "server_logs"
        self.proc: Optional[subprocess.Popen] = None

    def start(self) -> None:
        cmd = [
            sys.executable,
            str(ROOT_DIR / "main.py"),
            "--mode",
            self.mode,
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--db-path",
            str(self.db_path),
            "--log-dir",
            str(self.log_dir),
            "--metrics-interval",
            "1.0",
            "--log-level",
            "WARNING",
            *self.extra_args,
        ]
        creationflags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) if sys.platform == "win32" else 0
        self.proc = subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=creationflags,
        )
        wait_for_port("127.0.0.1", self.port, timeout=10.0)

    def stop(self) -> Dict[str, Any]:
        if self.proc is not None and self.proc.poll() is None:
            try:
                if sys.platform == "win32" and hasattr(signal, "CTRL_BREAK_EVENT"):
                    self.proc.send_signal(signal.CTRL_BREAK_EVENT)
                else:
                    self.proc.terminate()
                self.proc.wait(timeout=6.0)
            except subprocess.TimeoutExpired:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=3.0)

        # Read latest summary JSON if produced
        summaries = sorted(glob.glob(str(self.log_dir / "server_summary_*.json")))
        if summaries:
            try:
                return json.loads(Path(summaries[-1]).read_text(encoding="utf-8"))
            except Exception:
                pass
        return {}

    def kill_abruptly(self) -> None:
        """Simulate sudden server crash (for E5 failure & recovery)."""
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=3.0)

    def cleanup(self) -> None:
        shutil.rmtree(self.work_dir, ignore_errors=True)


def save_experiment_outputs(exp_id: str, rows: List[Dict[str, Any]], metadata: Dict[str, Any]) -> Dict[str, str]:
    ts = time.strftime("%Y%m%d_%H%M%S")
    json_path = LOGS_DIR / f"{exp_id}_{ts}.json"
    csv_path = LOGS_DIR / f"{exp_id}_{ts}.csv"

    json_path.write_text(json.dumps({"metadata": metadata, "results": rows}, indent=2), encoding="utf-8")
    if rows:
        fieldnames = list(rows[0].keys())
        with open(csv_path, "w", newline="", encoding="utf-8") as fp:
            writer = csv.DictWriter(fp, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
    return {"json": str(json_path), "csv": str(csv_path)}


def format_ci(values: List[float], unit: str = "") -> str:
    m, ci = mean_and_ci95(values)
    return f"{m:.2f} +/- {ci:.2f}{unit}"
