"""Automated verification suite for protocol framing, durability, idempotency, resume, and both servers."""

import asyncio
import sqlite3
import socket
import sys
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from client import ExamClient
from experiments.common import ManagedServer
from loadgen.simulator import LoadConfig, run_load_test
from protocol import encode_message, make_login, recv_frame


def test_partial_read_framing(port: int) -> None:
    """Send a LOGIN message 1 byte at a time to verify partial-read framing."""
    raw = encode_message(make_login("PARTIAL_STU", seq=1))
    with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
        for i in range(len(raw)):
            sock.sendall(raw[i : i + 1])
            time.sleep(0.002)
        resp = recv_frame(sock, read_timeout=5.0)
        assert resp["type"] == "ACK" and resp["ack_type"] == "LOGIN"
        assert resp["student_id"] == "PARTIAL_STU"


def test_mode(mode: str) -> None:
    print(f"--- Verifying mode={mode} ---")
    srv = ManagedServer(mode=mode, work_tag=f"verify_{mode}")
    try:
        srv.start()

        # 1. Partial read framing check
        test_partial_read_framing(srv.port)
        print(f"  [PASS] Partial read framing ({mode})")

        # 2. Full client flow: LOGIN -> GET_PAPER -> SAVE -> duplicate SAVE -> disconnect -> RESUME -> SUBMIT
        c = ExamClient(host="127.0.0.1", port=srv.port, student_id=f"TEST_{mode}")
        c.connect()
        login_ack = c.login()
        assert login_ack["status"] == "OK" and login_ack["session_token"]

        paper_ack = c.get_paper()
        assert len(paper_ack["paper"]["questions"]) >= 5

        s1 = c.save("Q1", "B")
        assert s1["status"] == "OK" and s1["durable"] is True and s1["duplicate"] is False

        s1_dup = c.retry_last_save()
        assert s1_dup["status"] == "OK" and s1_dup["duplicate"] is True

        c.close()
        res_ack = c.resume_with_backoff()
        assert res_ack["status"] == "OK"
        assert res_ack["saved_questions"].get("Q1") == "B"

        s2 = c.save("Q2", "C")
        assert s2["status"] == "OK"
        hb = c.heartbeat()
        assert hb["status"] == "OK" and hb["remaining_sec"] > 0

        sub = c.submit()
        assert sub["status"] == "OK" and sub["answer_count"] == 2
        c.close()
        print(f"  [PASS] LOGIN, GET_PAPER, SAVE, idempotent retry, RESUME, HEARTBEAT, SUBMIT ({mode})")

        # 3. Verify SQLite WAL mode and stored rows directly
        conn = sqlite3.connect(str(srv.db_path))
        jm = conn.execute("PRAGMA journal_mode;").fetchone()[0]
        rows = conn.execute(
            "SELECT question_id, answer FROM answers WHERE student_id = ?",
            (f"TEST_{mode}",),
        ).fetchall()
        conn.close()
        assert jm.lower() == "wal", f"Expected WAL mode, got {jm}"
        assert dict(rows) == {"Q1": "B", "Q2": "C"}
        print(f"  [PASS] SQLite WAL mode & durable answers verified ({mode})")

        # 4. Small load test (50 clients)
        cfg = LoadConfig(
            host="127.0.0.1",
            port=srv.port,
            clients=50,
            seed=99,
            login_burst_sec=0.5,
            saves_per_client=2,
            save_interval_sec=0.1,
            disconnect_prob=0.1,
            submit_burst_sec=0.5,
        )
        load_res = asyncio.run(run_load_test(cfg))
        assert load_res.acked_submits == 50, f"Expected 50 submits, got {load_res.acked_submits}"
        assert len(load_res.acked_saves) == 100
        print(f"  [PASS] 50-client load test ({mode}): 100 saves & 50 submits ACKed")
    finally:
        srv.stop()
        srv.cleanup()


def main() -> None:
    test_mode("threaded")
    test_mode("async")
    print("\nALL VERIFICATION TESTS PASSED!")


if __name__ == "__main__":
    main()
