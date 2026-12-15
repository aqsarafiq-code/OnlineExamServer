"""Session management, authoritative exam clock, and resume support."""

import threading
import time
import uuid
from typing import Any, Dict, Optional

from store import ExamStore


class SessionManager:
    """Manages student exam sessions with SQLite persistence for resume."""

    def __init__(
        self,
        store: ExamStore,
        exam_id: str,
        exam_title: str,
        exam_duration_sec: int,
        default_paper: Dict[str, Any],
    ) -> None:
        self.store = store
        self.exam_info = self.store.ensure_exam(exam_id, exam_title, exam_duration_sec, default_paper)
        self.exam_id = self.exam_info["exam_id"]
        self.duration_sec = int(self.exam_info["duration_sec"])
        self.start_time = float(self.exam_info["start_time"])
        self.paper = self.exam_info["paper"]

        self._lock = threading.RLock()
        self._sessions: Dict[str, Dict[str, Any]] = {}

    def remaining_sec(self) -> float:
        """Authoritative remaining exam time in seconds."""
        elapsed = time.time() - self.start_time
        return max(0.0, float(self.duration_sec) - elapsed)

    def is_exam_over(self) -> bool:
        return self.remaining_sec() <= 0.0

    def login(self, student_id: str, exam_id: Optional[str] = None) -> Dict[str, Any]:
        """Issue or recover a session token for student_id."""
        target_exam = exam_id or self.exam_id
        session = self.store.create_or_get_session(
            student_id=student_id,
            exam_id=target_exam,
            token_factory=lambda: uuid.uuid4().hex,
        )
        with self._lock:
            self._sessions[session["session_token"]] = session
        saved = self.store.get_student_answers(student_id)
        return {
            "session": session,
            "saved_questions": saved,
            "remaining_sec": self.remaining_sec(),
        }

    def validate(self, session_token: str) -> Optional[Dict[str, Any]]:
        """Validate a session token from cache or SQLite (survives server restarts)."""
        if not session_token:
            return None
        with self._lock:
            cached = self._sessions.get(session_token)
        if cached is not None:
            return cached

        db_sess = self.store.get_session(session_token)
        if db_sess is not None:
            with self._lock:
                self._sessions[session_token] = db_sess
        return db_sess

    def resume(self, session_token: str, student_id: str = "") -> Optional[Dict[str, Any]]:
        """Restore session after disconnect or server restart and list saved answers."""
        sess = self.validate(session_token)
        if sess is None:
            return None
        if student_id and sess["student_id"] != student_id:
            return None
        saved = self.store.get_student_answers(sess["student_id"])
        return {
            "session": sess,
            "saved_questions": saved,
            "remaining_sec": self.remaining_sec(),
        }

    def refresh_cached_session(self, session_token: str) -> Optional[Dict[str, Any]]:
        db_sess = self.store.get_session(session_token)
        if db_sess is not None:
            with self._lock:
                self._sessions[session_token] = db_sess
        return db_sess
