"""排程單筆改數量（PATCH /api/schedule/orders/{id}/qty）。"""
import os
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fastapi.testclient import TestClient

from app import database as db
from main import app


class OrderQtyEditTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        directory = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(patch.object(db, "DB_PATH", directory / "test.db"))
        self.stack.enter_context(patch.object(db, "DATA_DIR", directory))
        db.init_db()
        self.stack.enter_context(patch.dict(os.environ, {"PYTEST_CURRENT_TEST": "1"}))
        self.client = TestClient(app)

    def add(self, status="pending", po="4500012345", model="MODEL-A", qty=100, archived_at=""):
        with db.get_conn() as conn:
            return conn.execute(
                "INSERT INTO orders(po_number, model, pcb, order_qty, balance_qty, status, archived_at) "
                "VALUES(?, ?, 'PCB-1', ?, ?, ?, ?)",
                (po, model, qty, qty, status, archived_at),
            ).lastrowid

    def patch_qty(self, order_id, body):
        return self.client.patch(f"/api/schedule/orders/{order_id}/qty", json=body)

    def test_pending_update_and_read_back(self):
        order_id = self.add()
        response = self.patch_qty(order_id, {"order_qty": 250})
        self.assertEqual(response.status_code, 200, response.text)
        data = response.json()
        self.assertTrue(data["ok"])
        self.assertEqual(data["order_qty"], 250)
        self.assertFalse(data["merged_draft_stale"])
        order = db.get_order(order_id)
        self.assertEqual(order["order_qty"], 250)
        self.assertEqual(order["status"], "pending")
        # balance_qty 不動
        self.assertEqual(order["balance_qty"], 100)
        rows = self.client.get("/api/schedule/rows").json()["rows"]
        listed = [r for r in rows if r.get("id") == order_id]
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["order_qty"], 250)
        logs = db.get_activity_logs_by_action("order_qty_changed")
        self.assertEqual(len(logs), 1)
        self.assertEqual(logs[0]["detail"], "訂單 4500012345 (MODEL-A) 數量 100 → 250")

    def test_merged_can_update_without_draft(self):
        order_id = self.add(status="merged")
        with patch("app.routers.schedule.rebuild_merge_drafts") as rebuild:
            response = self.patch_qty(order_id, {"order_qty": 80})
        self.assertEqual(response.status_code, 200, response.text)
        rebuild.assert_not_called()
        self.assertEqual(db.get_order(order_id)["order_qty"], 80)
        self.assertEqual(db.get_order(order_id)["status"], "merged")

    def _add_active_draft(self, order_id):
        db.replace_merge_draft(order_id=order_id, main_file_path="", main_file_mtime_ns="", main_loaded_at="")

    def test_merged_with_draft_rebuilds_via_existing_function(self):
        order_id = self.add(status="merged")
        other_id = self.add(status="merged", model="MODEL-B")
        self._add_active_draft(order_id)
        self._add_active_draft(other_id)
        with patch("app.routers.schedule.rebuild_merge_drafts") as rebuild:
            response = self.patch_qty(order_id, {"order_qty": 60})
        self.assertEqual(response.status_code, 200, response.text)
        data = response.json()
        self.assertTrue(data["merged_draft_rebuilt"])
        self.assertFalse(data["merged_draft_stale"])
        rebuild.assert_called_once()
        self.assertEqual(sorted(rebuild.call_args[0][0]), sorted([order_id, other_id]))
        self.assertEqual(db.get_order(order_id)["order_qty"], 60)

    def test_merged_with_draft_rebuild_failure_returns_stale(self):
        order_id = self.add(status="merged")
        self._add_active_draft(order_id)
        # 測試環境沒有主檔，真正的 rebuild_merge_drafts 會失敗 → 回 stale
        response = self.patch_qty(order_id, {"order_qty": 70})
        self.assertEqual(response.status_code, 200, response.text)
        data = response.json()
        self.assertTrue(data["merged_draft_stale"])
        self.assertFalse(data["merged_draft_rebuilt"])
        self.assertEqual(db.get_order(order_id)["order_qty"], 70)

    def test_dispatched_completed_cancelled_archived_rejected_and_unchanged(self):
        cases = [
            self.add(status="dispatched"),
            self.add(status="completed"),
            self.add(status="cancelled"),
            self.add(status="pending", archived_at="2026-11-11 09:00:00"),
        ]
        for order_id in cases:
            with self.subTest(order_id=order_id):
                response = self.patch_qty(order_id, {"order_qty": 999})
                self.assertIn(response.status_code, (400, 409))
                self.assertEqual(db.get_order(order_id)["order_qty"], 100)
        self.assertEqual(db.get_activity_logs_by_action("order_qty_changed"), [])

    def test_invalid_qty_rejected(self):
        order_id = self.add()
        for bad in (0, -5, 1.5, 2.0, "abc", "10", None, True):
            with self.subTest(value=bad):
                response = self.patch_qty(order_id, {"order_qty": bad})
                self.assertIn(response.status_code, (400, 422))
                self.assertEqual(db.get_order(order_id)["order_qty"], 100)
        response = self.patch_qty(order_id, {})
        self.assertIn(response.status_code, (400, 422))
        self.assertEqual(db.get_order(order_id)["order_qty"], 100)

    def test_not_found(self):
        response = self.patch_qty(987654, {"order_qty": 5})
        self.assertEqual(response.status_code, 404)

    def test_requires_edit_auth(self):
        order_id = self.add()
        with patch.dict(os.environ):
            os.environ.pop("PYTEST_CURRENT_TEST", None)
            with patch("main.get_edit_auth_status", return_value=SimpleNamespace(authenticated=False)):
                response = self.patch_qty(order_id, {"order_qty": 5})
        self.assertEqual(response.status_code, 403)
        self.assertEqual(response.json().get("code"), "edit_auth_required")
        self.assertEqual(db.get_order(order_id)["order_qty"], 100)

    def test_other_orders_with_same_po_unaffected(self):
        target = self.add(po="4500099999", model="MODEL-A", qty=100)
        sibling = self.add(po="4500099999", model="MODEL-B", qty=200)
        sibling_same_model = self.add(po="4500099999", model="MODEL-A", qty=300, status="merged")
        response = self.patch_qty(target, {"order_qty": 150})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(db.get_order(target)["order_qty"], 150)
        self.assertEqual(db.get_order(sibling)["order_qty"], 200)
        self.assertEqual(db.get_order(sibling_same_model)["order_qty"], 300)


if __name__ == "__main__":
    unittest.main()
