import sqlite3
from contextlib import contextmanager


class ExamStore:
    """Small SQLite helper for users, questions, and exam scores."""

    def __init__(self, database_path):
        self.database_path = database_path
        self.create_tables()

    @contextmanager
    def connect(self):
        connection = sqlite3.connect(self.database_path)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA synchronous = FULL")

        try:
            yield connection
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def create_tables(self):
        with self.connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    username TEXT PRIMARY KEY,
                    password TEXT NOT NULL
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS questions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    exam_name TEXT NOT NULL,
                    question_text TEXT NOT NULL,
                    option_a TEXT NOT NULL,
                    option_b TEXT NOT NULL,
                    option_c TEXT NOT NULL,
                    option_d TEXT NOT NULL,
                    correct_option TEXT NOT NULL
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS scores (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT NOT NULL,
                    exam_name TEXT NOT NULL,
                    score INTEGER NOT NULL,
                    submitted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS answers (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT NOT NULL,
                    exam_name TEXT NOT NULL,
                    question_id INTEGER NOT NULL,
                    answer_option TEXT NOT NULL,
                    saved_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (question_id) REFERENCES questions(id)
                )
                """
            )
            connection.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS unique_answer
                ON answers (username, exam_name, question_id)
                """
            )

    def add_user(self, username, password):
        with self.connect() as connection:
            connection.execute(
                "INSERT INTO users (username, password) VALUES (?, ?)",
                (username, password),
            )

    def get_user(self, username):
        with self.connect() as connection:
            row = connection.execute(
                "SELECT username, password FROM users WHERE username = ?",
                (username,),
            ).fetchone()

        return dict(row) if row else None

    def add_question(
        self,
        exam_name,
        question_text,
        option_a,
        option_b,
        option_c,
        option_d,
        correct_option,
    ):
        with self.connect() as connection:
            cursor = connection.execute(
                """
                INSERT INTO questions
                    (exam_name, question_text, option_a, option_b,
                     option_c, option_d, correct_option)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    exam_name,
                    question_text,
                    option_a,
                    option_b,
                    option_c,
                    option_d,
                    correct_option,
                ),
            )
            return cursor.lastrowid

    def get_questions(self, exam_name):
        with self.connect() as connection:
            rows = connection.execute(
                """
                SELECT id, exam_name, question_text, option_a, option_b,
                       option_c, option_d, correct_option
                FROM questions
                WHERE exam_name = ?
                ORDER BY id
                """,
                (exam_name,),
            ).fetchall()

        return [dict(row) for row in rows]

    def save_answer(self, username, exam_name, question_id, answer_option):
        """Durably save one answer once for a student and question."""
        answer_option = answer_option.strip().upper()

        if answer_option not in ("A", "B", "C", "D"):
            raise ValueError("answer_option must be A, B, C, or D")

        with self.connect() as connection:
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO answers
                    (username, exam_name, question_id, answer_option)
                VALUES (?, ?, ?, ?)
                """,
                (username, exam_name, question_id, answer_option),
            )
            return cursor.rowcount == 1

    def get_answers(self, username, exam_name=None):
        with self.connect() as connection:
            if exam_name:
                rows = connection.execute(
                    """
                    SELECT id, username, exam_name, question_id,
                           answer_option, saved_at
                    FROM answers
                    WHERE username = ? AND exam_name = ?
                    ORDER BY question_id
                    """,
                    (username, exam_name),
                ).fetchall()
            else:
                rows = connection.execute(
                    """
                    SELECT id, username, exam_name, question_id,
                           answer_option, saved_at
                    FROM answers
                    WHERE username = ?
                    ORDER BY exam_name, question_id
                    """,
                    (username,),
                ).fetchall()

        return [dict(row) for row in rows]

    def save_score(self, username, exam_name, score):
        with self.connect() as connection:
            cursor = connection.execute(
                """
                INSERT INTO scores (username, exam_name, score)
                VALUES (?, ?, ?)
                """,
                (username, exam_name, score),
            )
            return cursor.lastrowid

    def get_scores(self, username=None):
        with self.connect() as connection:
            if username:
                rows = connection.execute(
                    """
                    SELECT id, username, exam_name, score, submitted_at
                    FROM scores
                    WHERE username = ?
                    ORDER BY id
                    """,
                    (username,),
                ).fetchall()
            else:
                rows = connection.execute(
                    """
                    SELECT id, username, exam_name, score, submitted_at
                    FROM scores
                    ORDER BY id
                    """
                ).fetchall()

        return [dict(row) for row in rows]
