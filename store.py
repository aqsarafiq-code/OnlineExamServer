"""Durable SQLite storage layer with WAL mode and configurable flush policies."""

import json
import queue
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple


@dataclass
class _WriteOp:
    fn: Callable[[sqlite3.Connection], Any]
    done: threading.Event
    result: Any = None
    error: Optional[BaseException] = None


class ExamStore:
    """Thread-safe SQLite storage supporting per-save flush and group commit."""

    def __init__(
        self,
        db_path: str,
        flush_policy: str = "per_save",
        synchronous_mode: str = "FULL",
        group_commit_ms: int = 25,
        group_commit_max_batch: int = 64,
    ) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.flush_policy = flush_policy
        self.synchronous_mode = synchronous_mode.upper()
        self.group_commit_ms = max(1, int(group_commit_ms))
        self.group_commit_max_batch = max(1, int(group_commit_max_batch))

        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._configure_pragmas()
        self._create_schema()

        self._stop_event = threading.Event()
        self._write_queue: queue.Queue[_WriteOp] = queue.Queue()
        self._writer_thread: Optional[threading.Thread] = None
        if self.flush_policy == "group_commit":
            self._writer_thread = threading.Thread(
                target=self._group_commit_loop, name="sqlite-group-commit", daemon=True
            )
            self._writer_thread.start()

    def _configure_pragmas(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            sync_val = "FULL" if self.synchronous_mode not in ("OFF", "NORMAL", "FULL", "EXTRA") else self.synchronous_mode
            cur.execute(f"PRAGMA synchronous={sync_val};")
            cur.execute("PRAGMA busy_timeout=5000;")
            cur.execute("PRAGMA temp_store=MEMORY;")

    def _create_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE;")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS exams (
                    exam_id TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    duration_sec INTEGER NOT NULL,
                    start_time REAL NOT NULL,
                    paper_json TEXT NOT NULL
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS sessions (
                    session_token TEXT PRIMARY KEY,
                    student_id TEXT NOT NULL UNIQUE,
                    exam_id TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    last_seen REAL NOT NULL,
                    last_seq INTEGER NOT NULL DEFAULT 0,
                    submitted INTEGER NOT NULL DEFAULT 0,
                    submitted_at REAL
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS answers (
                    student_id TEXT NOT NULL,
                    question_id TEXT NOT NULL,
                    answer TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (student_id, question_id)
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS processed_requests (
                    session_token TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    req_type TEXT NOT NULL,
                    response_json TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (session_token, seq)
                );
                """
            )
            cur.execute("COMMIT;")

    def _run_write(self, fn: Callable[[sqlite3.Connection], Any]) -> Any:
        """Execute a durable write using either per_save or group_commit policy."""
        if self.flush_policy == "group_commit" and self._writer_thread is not None:
            op = _WriteOp(fn=fn, done=threading.Event())
            self._write_queue.put(op)
            op.done.wait()
            if op.error is not None:
                raise op.error
            return op.result

        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE;")
            try:
                result = fn(self._conn)
                cur.execute("COMMIT;")
                return result
            except Exception:
                cur.execute("ROLLBACK;")
                raise

    def _group_commit_loop(self) -> None:
        """Batch multiple pending writes into a single durable SQLite transaction."""
        window_sec = self.group_commit_ms / 1000.0
        while not self._stop_event.is_set() or not self._write_queue.empty():
            try:
                first = self._write_queue.get(timeout=0.05)
            except queue.Empty:
                continue

            batch: List[_WriteOp] = [first]
            deadline = time.monotonic() + window_sec
            while len(batch) < self.group_commit_max_batch:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    batch.append(self._write_queue.get(timeout=remaining))
                except queue.Empty:
                    break

            with self._lock:
                cur = self._conn.cursor()
                try:
                    cur.execute("BEGIN IMMEDIATE;")
                    for op in batch:
                        try:
                            op.result = op.fn(self._conn)
                        except BaseException as exc:
                            op.error = exc
                    cur.execute("COMMIT;")
                except BaseException as commit_exc:
                    try:
                        cur.execute("ROLLBACK;")
                    except Exception:
                        pass
                    for op in batch:
                        if op.error is None:
                            op.error = commit_exc
                finally:
                    # Only wake callers AFTER COMMIT (or ROLLBACK) has finished
                    for op in batch:
                        op.done.set()

    def ensure_exam(self, exam_id: str, title: str, duration_sec: int, paper: Dict[str, Any]) -> Dict[str, Any]:
        """Load existing exam row or initialize a new one."""
        with self._lock:
            row = self._conn.execute(
                "SELECT exam_id, title, duration_sec, start_time, paper_json FROM exams WHERE exam_id = ?",
                (exam_id,),
            ).fetchone()
            if row is not None:
                return {
                    "exam_id": row["exam_id"],
                    "title": row["title"],
                    "duration_sec": int(row["duration_sec"]),
                    "start_time": float(row["start_time"]),
                    "paper": json.loads(row["paper_json"]),
                }

        now = time.time()
        paper_json = json.dumps(paper)

        def _insert(conn: sqlite3.Connection) -> Dict[str, Any]:
            conn.execute(
                """
                INSERT OR IGNORE INTO exams (exam_id, title, duration_sec, start_time, paper_json)
                VALUES (?, ?, ?, ?, ?)
                """,
                (exam_id, title, duration_sec, now, paper_json),
            )
            r = conn.execute(
                "SELECT exam_id, title, duration_sec, start_time, paper_json FROM exams WHERE exam_id = ?",
                (exam_id,),
            ).fetchone()
            return {
                "exam_id": r["exam_id"],
                "title": r["title"],
                "duration_sec": int(r["duration_sec"]),
                "start_time": float(r["start_time"]),
                "paper": json.loads(r["paper_json"]),
            }

        return self._run_write(_insert)

    def create_or_get_session(
        self, student_id: str, exam_id: str, token_factory: Callable[[], str]
    ) -> Dict[str, Any]:
        """Return existing session for student_id or create a durable new session."""
        now = time.time()

        def _tx(conn: sqlite3.Connection) -> Dict[str, Any]:
            row = conn.execute(
                "SELECT * FROM sessions WHERE student_id = ?",
                (student_id,),
            ).fetchone()
            if row is not None:
                conn.execute(
                    "UPDATE sessions SET last_seen = ? WHERE session_token = ?",
                    (now, row["session_token"]),
                )
                return dict(row)

            token = token_factory()
            conn.execute(
                """
                INSERT INTO sessions (session_token, student_id, exam_id, created_at, last_seen, last_seq, submitted, submitted_at)
                VALUES (?, ?, ?, ?, ?, 0, 0, NULL)
                """,
                (token, student_id, exam_id, now, now),
            )
            new_row = conn.execute(
                "SELECT * FROM sessions WHERE session_token = ?",
                (token,),
            ).fetchone()
            return dict(new_row)

        return self._run_write(_tx)

    def get_session(self, session_token: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE session_token = ?",
                (session_token,),
            ).fetchone()
            return dict(row) if row is not None else None

    def get_student_answers(self, student_id: str) -> Dict[str, str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT question_id, answer FROM answers WHERE student_id = ?",
                (student_id,),
            ).fetchall()
            return {row["question_id"]: row["answer"] for row in rows}

    def touch_session(self, session_token: str, seq: int) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            self._conn.execute(
                "UPDATE sessions SET last_seen = ?, last_seq = MAX(last_seq, ?) WHERE session_token = ?",
                (now, seq, session_token),
            )
            self._conn.execute("COMMIT;")

    def save_answer_durable(
        self,
        session_token: str,
        student_id: str,
        seq: int,
        question_id: str,
        answer: str,
        build_ack: Callable[[bool], Dict[str, Any]],
    ) -> Tuple[Dict[str, Any], bool]:
        """Durably save an answer with sequence-number idempotency."""
        now = time.time()

        def _tx(conn: sqlite3.Connection) -> Tuple[Dict[str, Any], bool]:
            cached = conn.execute(
                "SELECT response_json FROM processed_requests WHERE session_token = ? AND seq = ?",
                (session_token, seq),
            ).fetchone()
            if cached is not None:
                resp = json.loads(cached["response_json"])
                resp["duplicate"] = True
                return resp, True

            conn.execute(
                """
                INSERT INTO answers (student_id, question_id, answer, seq, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(student_id, question_id) DO UPDATE SET
                    answer = CASE WHEN excluded.seq >= answers.seq THEN excluded.answer ELSE answers.answer END,
                    seq = MAX(answers.seq, excluded.seq),
                    updated_at = excluded.updated_at
                """,
                (student_id, question_id, answer, seq, now),
            )
            conn.execute(
                "UPDATE sessions SET last_seen = ?, last_seq = MAX(last_seq, ?) WHERE session_token = ?",
                (now, seq, session_token),
            )
            resp = build_ack(False)
            conn.execute(
                """
                INSERT INTO processed_requests (session_token, seq, req_type, response_json, created_at)
                VALUES (?, ?, 'SAVE', ?, ?)
                """,
                (session_token, seq, json.dumps(resp), now),
            )
            return resp, False

        return self._run_write(_tx)

    def submit_exam_durable(
        self,
        session_token: str,
        student_id: str,
        seq: int,
        build_ack: Callable[[int, float, bool], Dict[str, Any]],
    ) -> Tuple[Dict[str, Any], bool]:
        """Durably mark an exam session as submitted with idempotency."""
        now = time.time()

        def _tx(conn: sqlite3.Connection) -> Tuple[Dict[str, Any], bool]:
            cached = conn.execute(
                "SELECT response_json FROM processed_requests WHERE session_token = ? AND seq = ?",
                (session_token, seq),
            ).fetchone()
            if cached is not None:
                resp = json.loads(cached["response_json"])
                resp["duplicate"] = True
                return resp, True

            sess = conn.execute(
                "SELECT submitted, submitted_at FROM sessions WHERE session_token = ?",
                (session_token,),
            ).fetchone()
            already_submitted = bool(sess and sess["submitted"])
            submitted_at = float(sess["submitted_at"]) if (already_submitted and sess["submitted_at"]) else now

            if not already_submitted:
                conn.execute(
                    """
                    UPDATE sessions
                    SET submitted = 1, submitted_at = ?, last_seen = ?, last_seq = MAX(last_seq, ?)
                    WHERE session_token = ?
                    """,
                    (submitted_at, now, seq, session_token),
                )

            count_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM answers WHERE student_id = ?",
                (student_id,),
            ).fetchone()
            answer_count = int(count_row["cnt"]) if count_row else 0
            resp = build_ack(answer_count, submitted_at, already_submitted)
            conn.execute(
                """
                INSERT INTO processed_requests (session_token, seq, req_type, response_json, created_at)
                VALUES (?, ?, 'SUBMIT', ?, ?)
                """,
                (session_token, seq, json.dumps(resp), now),
            )
            return resp, already_submitted

        return self._run_write(_tx)

    def get_summary_counts(self) -> Dict[str, int]:
        """Return counts of sessions, submitted sessions, and saved answers."""
        with self._lock:
            sess_cnt = self._conn.execute("SELECT COUNT(*) FROM sessions").fetchone()[0]
            sub_cnt = self._conn.execute("SELECT COUNT(*) FROM sessions WHERE submitted = 1").fetchone()[0]
            ans_cnt = self._conn.execute("SELECT COUNT(*) FROM answers").fetchone()[0]
            req_cnt = self._conn.execute("SELECT COUNT(*) FROM processed_requests").fetchone()[0]
            return {
                "sessions": int(sess_cnt),
                "submitted": int(sub_cnt),
                "answers": int(ans_cnt),
                "processed_requests": int(req_cnt),
            }

    def close(self) -> None:
        self._stop_event.set()
        if self._writer_thread is not None and self._writer_thread.is_alive():
            self._writer_thread.join(timeout=5.0)
        with self._lock:
            try:
                self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            except Exception:
                pass
            self._conn.close()
