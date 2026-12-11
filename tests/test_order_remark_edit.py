"""排程單筆改備註（PATCH /api/schedule/orders/{id}/remark）。"""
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


class OrderRemarkEditTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        directory = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(patch.object(db, "DB_PATH", directory / "test.db"))
        self.stack.enter_context(patch.object(db, "DATA_DIR", directory))
        db.init_db()
        self.stack.enter_context(patch.dict(os.environ, {"PYTEST_CURRENT_TEST": "1"}))
        self.client = TestClient(app)

    def add(self, status="pending", po="4500012345", model="MODEL-A", qty=100, remark="原備註", archived_at=""):
        with db.get_conn() as conn:
            return conn.execute(
                "INSERT INTO orders(po_number, model, pcb, order_qty, balance_qty, delivery_date, ship_date, "
                "status, remark, archived_at) VALUES(?, ?, 'PCB-1', ?, ?, '2026-12-20', '2026-12-18', ?, ?, ?)",
                (po, model, qty, qty, status, remark, archived_at),
            ).lastrowid

    def patch_remark(self, order_id, body):
        return self.client.patch(f"/api/schedule/orders/{order_id}/remark", json=body)

    def test_pending_update_and_read_back(self):
        order_id = self.add()
        with patch("app.routers.schedule.rebuild_merge_drafts") as rebuild:
            response = self.patch_remark(order_id, {"remark": "  急件 先出 50  "})
        self.assertEqual(response.status_code, 200, response.text)
        rebuild.assert_not_called()
        data = response.json()
        self.assertTrue(data["ok"])
        self.assertEqual(data["remark"], "  急件 先出 50  ")
        order = db.get_order(order_id)
        # 前後空白照原樣存
        self.assertEqual(order["remark"], "  急件 先出 50  ")
        self.assertEqual(order["status"], "pending")
        rows = self.client.get("/api/schedule/rows").json()["rows"]
        listed = [r for r in rows if r.get("id") == order_id]
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["remark"], "  急件 先出 50  ")
        logs = db.get_activity_logs_by_action("order_remark_changed")
        self.assertEqual(len(logs), 1)
        self.assertEqual(logs[0]["detail"], "訂單 4500012345 (MODEL-A) 備註 原備註 →   急件 先出 50  ")

    def test_merged_can_update_without_draft_rebuild(self):
        order_id = self.add(status="merged")
        db.replace_merge_draft(order_id=order_id, main_file_path="", main_file_mtime_ns="", main_loaded_at="")
        with patch("app.routers.schedule.rebuild_merge_drafts") as rebuild:
            response = self.patch_remark(order_id, {"remark": "已 merge 改備註"})
        self.assertEqual(response.status_code, 200, response.text)
        rebuild.assert_not_called()
        order = db.get_order(order_id)
        self.assertEqual(order["remark"], "已 merge 改備註")
        self.assertEqual(order["status"], "merged")

    def test_clear_remark(self):
        order_id = self.add()
        response = self.patch_remark(order_id, {"remark": ""})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(db.get_order(order_id)["remark"], "")

    def test_dispatched_completed_cancelled_archived_rejected_and_unchanged(self):
        cases = [
            self.add(status="dispatched"),
            self.add(status="completed"),
            self.add(status="cancelled"),
            self.add(status="pending", archived_at="2026-11-11 09:00:00"),
        ]
        for order_id in cases:
            with self.subTest(order_id=order_id):
                response = self.patch_remark(order_id, {"remark": "不該寫進去"})
                self.assertEqual(response.status_code, 409)
                self.assertEqual(db.get_order(order_id)["remark"], "原備註")
        self.assertEqual(db.get_activity_logs_by_action("order_remark_changed"), [])

    def test_non_string_rejected(self):
        order_id = self.add()
        for bad in (123, 1.5, True, None, ["a"], {"a": 1}):
            with self.subTest(value=bad):
                response = self.patch_remark(order_id, {"remark": bad})
                self.assertIn(response.status_code, (400, 422))
                self.assertEqual(db.get_order(order_id)["remark"], "原備註")
        response = self.patch_remark(order_id, {})
        self.assertIn(response.status_code, (400, 422))
        self.assertEqual(db.get_order(order_id)["remark"], "原備註")

    def test_not_found(self):
        response = self.patch_remark(987654, {"remark": "x"})
        self.assertEqual(response.status_code, 404)

    def test_requires_edit_auth(self):
        order_id = self.add()
        with patch.dict(os.environ):
            os.environ.pop("PYTEST_CURRENT_TEST", None)
            with patch("main.get_edit_auth_status", return_value=SimpleNamespace(authenticated=False)):
                response = self.patch_remark(order_id, {"remark": "x"})
        self.assertEqual(response.status_code, 403)
        self.assertEqual(response.json().get("code"), "edit_auth_required")
        self.assertEqual(db.get_order(order_id)["remark"], "原備註")

    def test_other_orders_with_same_po_unaffected(self):
        target = self.add(po="4500099999", model="MODEL-A", remark="A")
        sibling = self.add(po="4500099999", model="MODEL-B", remark="B")
        sibling_same_model = self.add(po="4500099999", model="MODEL-A", remark="C", status="merged")
        response = self.patch_remark(target, {"remark": "A 新"})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(db.get_order(target)["remark"], "A 新")
        self.assertEqual(db.get_order(sibling)["remark"], "B")
        self.assertEqual(db.get_order(sibling_same_model)["remark"], "C")

    def test_qty_and_dates_unchanged(self):
        order_id = self.add(qty=321)
        before = db.get_order(order_id)
        response = self.patch_remark(order_id, {"remark": "只改備註"})
        self.assertEqual(response.status_code, 200, response.text)
        after = db.get_order(order_id)
        for field in ("order_qty", "balance_qty", "delivery_date", "ship_date", "status", "po_number",
                      "model", "pcb", "code", "sort_order"):
            with self.subTest(field=field):
                self.assertEqual(after[field], before[field])
        self.assertEqual(after["order_qty"], 321)
        self.assertEqual(after["delivery_date"], "2026-12-20")
        self.assertEqual(after["ship_date"], "2026-12-18")


if __name__ == "__main__":
    unittest.main()
