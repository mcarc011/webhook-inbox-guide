"""Executable acceptance examples for the tutorial; uses only synthetic payloads."""

import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from inbox import ConflictingDelivery, Inbox, create_app


class InboxTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "test.sqlite3"
        self.store = Inbox(self.path)

    def tearDown(self):
        self.temp.cleanup()

    def counts(self):
        with closing(self.store.connect()) as con:
            return tuple(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                         for table in ("inbox", "work"))

    def test_retry_creates_only_one_durable_work_item(self):
        self.assertTrue(self.store.accept("demo", "evt-1", {"kind": "item.ready", "n": 1}))
        self.assertFalse(self.store.accept("demo", "evt-1", {"n": 1, "kind": "item.ready"}))
        self.assertEqual(self.counts(), (1, 1))

    def test_reused_id_with_different_body_is_rejected(self):
        self.store.accept("demo", "evt-1", {"n": 1})
        with self.assertRaises(ConflictingDelivery):
            self.store.accept("demo", "evt-1", {"n": 2})
        self.assertEqual(self.counts(), (1, 1))

    def test_concurrent_retries_have_one_creator(self):
        with ThreadPoolExecutor(max_workers=16) as pool:
            created = list(pool.map(lambda _: self.store.accept("demo", "evt-race", {"n": 1}), range(32)))
        self.assertEqual(sum(created), 1)
        self.assertEqual(self.counts(), (1, 1))

    def test_failed_enqueue_rolls_back_inbox_insert(self):
        with closing(self.store.connect()) as con:
            con.execute("""CREATE TRIGGER reject_work BEFORE INSERT ON work
                           BEGIN SELECT RAISE(ABORT, 'injected enqueue failure'); END;""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.accept("demo", "evt-fail", {"n": 1})
        self.assertEqual(self.counts(), (0, 0))

    def test_same_identifier_can_exist_in_two_source_namespaces(self):
        self.store.accept("provider-a", "1", {"n": 1})
        self.store.accept("provider-b", "1", {"n": 2})
        self.assertEqual(self.counts(), (2, 2))

    def test_http_contract(self):
        with TestClient(create_app(self.path)) as client:
            headers = {"X-Delivery-ID": "evt-http"}
            first = client.post("/webhooks/demo", headers=headers, json={"n": 1})
            second = client.post("/webhooks/demo", headers=headers, json={"n": 1})
            conflict = client.post("/webhooks/demo", headers=headers, json={"n": 2})
            missing_id = client.post("/webhooks/demo", json={"n": 1})
        self.assertEqual(first.status_code, 202)
        self.assertEqual(first.json()["duplicate"], False)
        self.assertEqual(second.status_code, 202)
        self.assertEqual(second.json()["duplicate"], True)
        self.assertEqual(conflict.status_code, 409)
        self.assertEqual(missing_id.status_code, 422)
        self.assertEqual(self.counts(), (1, 1))

    def test_temporary_lock_returns_retryable_http_response(self):
        with TestClient(create_app(self.path)) as client:
            with closing(self.store.connect()) as locker:
                locker.execute("BEGIN IMMEDIATE")
                response = client.post("/webhooks/demo", headers={"X-Delivery-ID": "evt-busy"}, json={"n": 1})
                locker.rollback()
            retry = client.post("/webhooks/demo", headers={"X-Delivery-ID": "evt-busy"}, json={"n": 1})
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.headers["Retry-After"], "1")
        self.assertEqual(retry.status_code, 202)
        self.assertEqual(self.counts(), (1, 1))

    def test_extended_lock_codes_preserve_http_retry_contract(self):
        cases = (
            (sqlite3.SQLITE_BUSY_RECOVERY, 503),
            (sqlite3.SQLITE_LOCKED_SHAREDCACHE, 503),
            (sqlite3.SQLITE_FULL, 500),
            ("261", 500),
            (None, 500),
        )
        with TestClient(create_app(self.path), raise_server_exceptions=False) as client:
            for error_code, expected_status in cases:
                with self.subTest(error_code=error_code):
                    error = sqlite3.OperationalError("injected database failure")
                    error.sqlite_errorcode = error_code
                    with patch.object(Inbox, "accept", side_effect=error):
                        response = client.post(
                            "/webhooks/demo",
                            headers={"X-Delivery-ID": "evt-code"},
                            json={"n": 1},
                        )
                    self.assertEqual(response.status_code, expected_status)
                    if expected_status == 503:
                        self.assertEqual(response.headers["Retry-After"], "1")
                    else:
                        self.assertNotIn("Retry-After", response.headers)
        self.assertEqual(self.counts(), (0, 0))


if __name__ == "__main__":
    unittest.main(verbosity=2)
