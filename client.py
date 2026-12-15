"""Individual student TCP client with interactive console and automated demo modes."""

import argparse
import json
import random
import socket
import time
from typing import Any, Dict, Optional

from protocol import (
    configure_socket,
    make_get_paper,
    make_heartbeat,
    make_login,
    make_resume,
    make_save,
    make_submit,
    recv_frame,
    send_frame,
)


class ExamClient:
    """Single-student stateful TCP client with sequence tracking and reconnect/resume."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9000,
        student_id: str = "S001",
        exam_id: str = "CS301-MIDTERM",
        tcp_nodelay: bool = True,
        timeout: float = 10.0,
    ) -> None:
        self.host = host
        self.port = port
        self.student_id = student_id
        self.exam_id = exam_id
        self.tcp_nodelay = tcp_nodelay
        self.timeout = timeout

        self.sock: Optional[socket.socket] = None
        self.session_token: str = ""
        self.seq: int = 0
        self.last_save_msg: Optional[Dict[str, Any]] = None
        self.saved_questions: Dict[str, str] = {}

    def connect(self) -> float:
        """Open a TCP connection and return setup latency in milliseconds."""
        self.close()
        t0 = time.perf_counter()
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        s.connect((self.host, self.port))
        configure_socket(s, tcp_nodelay=self.tcp_nodelay, so_keepalive=True)
        self.sock = s
        return (time.perf_counter() - t0) * 1000.0

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    def _next_seq(self) -> int:
        self.seq += 1
        return self.seq

    def _request(self, msg: Dict[str, Any]) -> Dict[str, Any]:
        if self.sock is None:
            raise RuntimeError("Not connected. Run connect() or resume() first.")
        send_frame(self.sock, msg)
        return recv_frame(self.sock, read_timeout=self.timeout)

    def login(self) -> Dict[str, Any]:
        if self.sock is None:
            self.connect()
        resp = self._request(make_login(self.student_id, seq=self._next_seq(), exam_id=self.exam_id))
        if resp.get("status") == "OK":
            self.session_token = resp["session_token"]
            self.saved_questions = dict(resp.get("saved_questions", {}))
            self.seq = max(self.seq, int(resp.get("last_seq", self.seq)))
        return resp

    def get_paper(self) -> Dict[str, Any]:
        return self._request(make_get_paper(self.session_token, seq=self._next_seq()))

    def save(self, question_id: str, answer: str) -> Dict[str, Any]:
        msg = make_save(self.session_token, seq=self._next_seq(), question_id=question_id, answer=answer)
        self.last_save_msg = msg
        resp = self._request(msg)
        if resp.get("status") == "OK":
            self.saved_questions[question_id] = answer
        return resp

    def retry_last_save(self) -> Dict[str, Any]:
        """Re-send the exact previous SAVE (same seq) to verify server idempotency."""
        if not self.last_save_msg:
            raise RuntimeError("No previous SAVE message to retry.")
        return self._request(self.last_save_msg)

    def heartbeat(self) -> Dict[str, Any]:
        return self._request(make_heartbeat(self.session_token, seq=self._next_seq()))

    def submit(self) -> Dict[str, Any]:
        return self._request(make_submit(self.session_token, seq=self._next_seq()))

    def resume_with_backoff(self, max_attempts: int = 5, base_delay: float = 0.2) -> Dict[str, Any]:
        """Reconnect using exponential backoff + jitter and send RESUME."""
        last_err: Optional[Exception] = None
        for attempt in range(max_attempts):
            try:
                self.connect()
                resp = self._request(
                    make_resume(self.session_token, seq=self._next_seq(), student_id=self.student_id)
                )
                if resp.get("status") == "OK":
                    self.saved_questions = dict(resp.get("saved_questions", {}))
                    self.seq = max(self.seq, int(resp.get("last_seq", self.seq)))
                return resp
            except OSError as exc:
                last_err = exc
                jitter = random.uniform(0.0, base_delay)
                time.sleep(base_delay * (2 ** attempt) + jitter)
        raise RuntimeError(f"Failed to resume after {max_attempts} attempts: {last_err}")


def run_demo(client: ExamClient) -> None:
    print(f"=== Automated Student Demo ({client.student_id} -> {client.host}:{client.port}) ===")
    setup_ms = client.connect()
    print(f"[1] Connected in {setup_ms:.2f} ms")

    resp = client.login()
    print(f"[2] LOGIN -> token={resp.get('session_token')}, remaining={resp.get('remaining_sec')}s")

    paper_resp = client.get_paper()
    q_count = len(paper_resp.get("paper", {}).get("questions", []))
    print(f"[3] GET_PAPER -> received {q_count} questions")

    s1 = client.save("Q1", "B")
    print(f"[4] SAVE Q1=B -> status={s1.get('status')}, durable={s1.get('durable')}, duplicate={s1.get('duplicate')}")

    s1_dup = client.retry_last_save()
    print(f"[5] RETRY SAVE Q1 (same seq) -> status={s1_dup.get('status')}, duplicate={s1_dup.get('duplicate')}")

    print("[6] Simulating abrupt disconnect...")
    client.close()
    time.sleep(0.2)

    res = client.resume_with_backoff()
    print(f"[7] RESUME -> status={res.get('status')}, saved_questions={res.get('saved_questions')}")

    s2 = client.save("Q2", "A")
    print(f"[8] SAVE Q2=A -> status={s2.get('status')}, remaining={s2.get('remaining_sec')}s")

    hb = client.heartbeat()
    print(f"[9] HEARTBEAT -> status={hb.get('status')}, remaining={hb.get('remaining_sec')}s")

    sub = client.submit()
    print(f"[10] SUBMIT -> status={sub.get('status')}, answer_count={sub.get('answer_count')}")
    client.close()
    print("=== Demo completed successfully ===")


def run_interactive(client: ExamClient) -> None:
    print("Interactive Exam Client. Commands:")
    print("  login | paper | save <QID> <ANS> | retry | heartbeat | disconnect | resume | submit | status | quit")
    while True:
        try:
            raw = input(f"{client.student_id}> ").strip()
        except (EOFError, KeyboardInterrupt):
            break
        if not raw:
            continue
        parts = raw.split()
        cmd = parts[0].lower()
        try:
            if cmd == "login":
                print(json.dumps(client.login(), indent=2))
            elif cmd == "paper":
                print(json.dumps(client.get_paper(), indent=2))
            elif cmd == "save" and len(parts) >= 3:
                print(json.dumps(client.save(parts[1], " ".join(parts[2:])), indent=2))
            elif cmd == "retry":
                print(json.dumps(client.retry_last_save(), indent=2))
            elif cmd == "heartbeat":
                print(json.dumps(client.heartbeat(), indent=2))
            elif cmd == "disconnect":
                client.close()
                print("Disconnected TCP socket (session token retained for resume).")
            elif cmd == "resume":
                print(json.dumps(client.resume_with_backoff(), indent=2))
            elif cmd == "submit":
                print(json.dumps(client.submit(), indent=2))
            elif cmd == "status":
                print(
                    json.dumps(
                        {
                            "connected": client.sock is not None,
                            "student_id": client.student_id,
                            "session_token": client.session_token,
                            "seq": client.seq,
                            "saved_questions": client.saved_questions,
                        },
                        indent=2,
                    )
                )
            elif cmd in ("quit", "exit"):
                break
            else:
                print("Unknown or incomplete command.")
        except Exception as exc:
            print(f"Error: {exc}")
    client.close()


def main() -> None:
    p = argparse.ArgumentParser(description="Online Exam Student TCP Client")
    p.add_argument("--host", default="127.0.0.1", help="Server IP/host")
    p.add_argument("--port", type=int, default=9000, help="Server TCP port")
    p.add_argument("--student", default="S001", help="Student ID")
    p.add_argument("--exam-id", default="CS301-MIDTERM", help="Exam ID")
    p.add_argument("--no-nodelay", dest="nodelay", action="store_false", default=True, help="Disable TCP_NODELAY")
    p.add_argument("--demo", action="store_true", help="Run automated single-student demo and exit")
    args = p.parse_args()

    client = ExamClient(
        host=args.host,
        port=args.port,
        student_id=args.student,
        exam_id=args.exam_id,
        tcp_nodelay=args.nodelay,
    )
    if args.demo:
        run_demo(client)
    else:
        run_interactive(client)


if __name__ == "__main__":
    main()
