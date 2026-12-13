import os
import socket
import tempfile
import unittest

from server.protocol import receive_message, send_message
from server.store import ExamStore


class ProtocolTests(unittest.TestCase):
    def test_message_round_trip(self):
        left, right = socket.socketpair()

        try:
            sent = {"action": "LOGIN", "username": "student1"}
            send_message(left, sent)
            received = receive_message(right)
            self.assertEqual(received, sent)
        finally:
            left.close()
            right.close()

    def test_partial_body_read(self):
        class SmallChunkSocket:
            def __init__(self, data):
                self.chunks = [data[index:index + 2]
                               for index in range(0, len(data), 2)]

            def recv(self, size):
                if not self.chunks:
                    return b""

                chunk = self.chunks.pop(0)
                return chunk[:size]

        payload = {"action": "SAVE", "answer": "A"}
        import json
        import struct

        body = json.dumps(payload).encode("utf-8")
        framed_message = struct.pack("!I", len(body)) + body

        received = receive_message(SmallChunkSocket(framed_message))

        self.assertEqual(received, payload)


class StoreTests(unittest.TestCase):
    def setUp(self):
        file_descriptor, self.database_path = tempfile.mkstemp(suffix=".db")
        os.close(file_descriptor)
        self.store = ExamStore(self.database_path)

    def tearDown(self):
        os.unlink(self.database_path)

    def test_answer_is_saved_once(self):
        self.store.add_user("student1", "password")
        question_id = self.store.add_question(
            "Networks",
            "What is TCP?",
            "Protocol",
            "Router",
            "Cable",
            "Switch",
            "A",
        )

        first_save = self.store.save_answer(
            "student1", "Networks", question_id, "a"
        )
        duplicate_save = self.store.save_answer(
            "student1", "Networks", question_id, "A"
        )

        answers = self.store.get_answers("student1", "Networks")

        self.assertTrue(first_save)
        self.assertFalse(duplicate_save)
        self.assertEqual(len(answers), 1)
        self.assertEqual(answers[0]["answer_option"], "A")

    def test_answer_list_survives_store_reopen(self):
        question_id = self.store.add_question(
            "Networks",
            "What is TCP?",
            "Protocol",
            "Router",
            "Cable",
            "Switch",
            "A",
        )
        self.store.save_answer("student1", "Networks", question_id, "A")

        reopened_store = ExamStore(self.database_path)
        answers = reopened_store.get_answers("student1", "Networks")

        self.assertEqual(len(answers), 1)
        self.assertEqual(answers[0]["answer_option"], "A")


if __name__ == "__main__":
    unittest.main()
