"""Shared exam application logic used by both threaded and asyncio servers."""

import time
from typing import Any, Dict

from config import DEFAULT_PAPER, ServerConfig
from limits import ConnectionLimiter
from metrics import ServerMetrics
from protocol import make_ack, make_error
from session import SessionManager
from store import ExamStore


class ExamService:
    """Stateless-per-request dispatcher backed by durable store, sessions, limits, and metrics."""

    def __init__(self, config: ServerConfig) -> None:
        self.config = config
        self.store = ExamStore(
            db_path=config.db_path,
            flush_policy=config.flush_policy,
            synchronous_mode=config.synchronous_mode,
            group_commit_ms=config.group_commit_ms,
            group_commit_max_batch=config.group_commit_max_batch,
        )
        self.sessions = SessionManager(
            store=self.store,
            exam_id=config.exam_id,
            exam_title=config.exam_title,
            exam_duration_sec=config.exam_duration_sec,
            default_paper=DEFAULT_PAPER,
        )
        self.limits = ConnectionLimiter(config)
        self.metrics = ServerMetrics(
            mode=config.mode,
            log_dir=config.log_dir,
            snapshot_interval_sec=config.metrics_interval_sec,
        )

    def handle_message(self, msg: Dict[str, Any], client_ip: str) -> Dict[str, Any]:
        """Process one decoded client message and return an ACK or ERROR dict."""
        t0 = time.perf_counter()
        req_type = str(msg.get("type", "UNKNOWN"))
        seq = msg.get("seq", 0)
        if not isinstance(seq, int):
            seq = 0
        session_token = str(msg.get("session_token", ""))
        rem = self.sessions.remaining_sec()

        if not self.limits.try_acquire_inflight():
            resp = make_error(req_type, seq, "SERVER_OVERLOADED", "Too many in-flight requests", rem)
            self.metrics.record_request(req_type, (time.perf_counter() - t0) * 1000.0, "SERVER_OVERLOADED")
            return resp

        try:
            allowed, reason = self.limits.check_request_rate(client_ip, session_token)
            if not allowed:
                resp = make_error(req_type, seq, reason, "Rate limit exceeded; retry with backoff", rem)
                self.metrics.record_request(req_type, (time.perf_counter() - t0) * 1000.0, reason)
                return resp

            resp = self._dispatch(req_type, seq, msg)
            err_code = resp.get("code", "") if resp.get("type") == "ERROR" else ""
            self.metrics.record_request(req_type, (time.perf_counter() - t0) * 1000.0, err_code)
            return resp
        except Exception as exc:
            resp = make_error(req_type, seq, "INTERNAL_ERROR", str(exc), self.sessions.remaining_sec())
            self.metrics.record_request(req_type, (time.perf_counter() - t0) * 1000.0, "INTERNAL_ERROR")
            return resp
        finally:
            self.limits.release_inflight()

    def _dispatch(self, req_type: str, seq: int, msg: Dict[str, Any]) -> Dict[str, Any]:
        rem = self.sessions.remaining_sec()

        if req_type == "LOGIN":
            student_id = str(msg.get("student_id", "")).strip()
            if not student_id:
                return make_error("LOGIN", seq, "BAD_REQUEST", "student_id is required", rem)
            exam_id = str(msg.get("exam_id", self.config.exam_id)).strip() or self.config.exam_id
            data = self.sessions.login(student_id=student_id, exam_id=exam_id)
            sess = data["session"]
            return make_ack(
                "LOGIN",
                seq,
                data["remaining_sec"],
                session_token=sess["session_token"],
                student_id=sess["student_id"],
                exam_id=sess["exam_id"],
                saved_questions=data["saved_questions"],
                last_seq=int(sess["last_seq"]),
                submitted=bool(sess["submitted"]),
            )

        if req_type == "RESUME":
            token = str(msg.get("session_token", "")).strip()
            student_id = str(msg.get("student_id", "")).strip()
            if not token:
                return make_error("RESUME", seq, "BAD_REQUEST", "session_token is required", rem)
            data = self.sessions.resume(token, student_id=student_id)
            if data is None:
                return make_error("RESUME", seq, "INVALID_SESSION", "Session token not found", rem)
            sess = data["session"]
            return make_ack(
                "RESUME",
                seq,
                data["remaining_sec"],
                session_token=sess["session_token"],
                student_id=sess["student_id"],
                saved_questions=data["saved_questions"],
                last_seq=int(sess["last_seq"]),
                submitted=bool(sess["submitted"]),
            )

        # Remaining commands require a valid session_token
        token = str(msg.get("session_token", "")).strip()
        sess = self.sessions.validate(token)
        if sess is None:
            return make_error(req_type, seq, "INVALID_SESSION", "Invalid or expired session_token", rem)

        if req_type == "GET_PAPER":
            self.store.touch_session(token, seq)
            return make_ack("GET_PAPER", seq, rem, paper=self.sessions.paper)

        if req_type == "HEARTBEAT":
            self.store.touch_session(token, seq)
            return make_ack("HEARTBEAT", seq, rem, server_time=round(time.time(), 3))

        if req_type == "SAVE":
            if self.sessions.is_exam_over():
                return make_error("SAVE", seq, "EXAM_ENDED", "Exam time has expired", 0.0)
            question_id = str(msg.get("question_id", "")).strip()
            answer = str(msg.get("answer", ""))
            if not question_id:
                return make_error("SAVE", seq, "BAD_REQUEST", "question_id is required", rem)

            # Refresh session submission state from DB before writing
            fresh = self.sessions.refresh_cached_session(token) or sess
            if fresh.get("submitted"):
                return make_error("SAVE", seq, "ALREADY_SUBMITTED", "Exam already submitted", rem)

            resp, _dup = self.store.save_answer_durable(
                session_token=token,
                student_id=sess["student_id"],
                seq=seq,
                question_id=question_id,
                answer=answer,
                build_ack=lambda is_dup: make_ack(
                    "SAVE",
                    seq,
                    self.sessions.remaining_sec(),
                    question_id=question_id,
                    duplicate=is_dup,
                    durable=True,
                ),
            )
            return resp

        if req_type == "SUBMIT":
            resp, _already = self.store.submit_exam_durable(
                session_token=token,
                student_id=sess["student_id"],
                seq=seq,
                build_ack=lambda ans_cnt, sub_at, already_sub: make_ack(
                    "SUBMIT",
                    seq,
                    self.sessions.remaining_sec(),
                    answer_count=ans_cnt,
                    submitted_at=round(sub_at, 3),
                    already_submitted=already_sub,
                    duplicate=False,
                    durable=True,
                ),
            )
            self.sessions.refresh_cached_session(token)
            return resp

        return make_error(req_type, seq, "UNSUPPORTED_TYPE", f"Unsupported message type: {req_type}", rem)

    def close(self) -> Dict[str, Any]:
        summary = self.metrics.stop_and_flush()
        summary["store_counts"] = self.store.get_summary_counts()
        self.store.close()
        return summary
