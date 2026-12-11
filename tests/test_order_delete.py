"""排程單筆刪除訂單（DELETE /api/schedule/orders/{id}）。"""
import os
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fastapi.testclient import TestClient

from app import database as db
from app.services import merge_drafts
from main import app


class OrderDeleteTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.directory = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(patch.object(db, "DB_PATH", self.directory / "test.db"))
        self.stack.enter_context(patch.object(db, "DATA_DIR", self.directory))
        self.draft_root = self.directory / "merge_drafts"
        self.draft_root.mkdir()
        self.stack.enter_context(patch.object(merge_drafts, "MERGE_DRAFT_DIR", self.draft_root))
        db.init_db()
        self.stack.enter_context(patch.dict(os.environ, {"PYTEST_CURRENT_TEST": "1"}))
        self.client = TestClient(app)

    def add(self, status="pending", po="4500012345", model="MODEL-A", qty=100, archived_at="",
            delivery="2026-12-31", remark=""):
        with db.get_conn() as conn:
            return conn.execute(
                "INSERT INTO orders(po_number, model, pcb, order_qty, balance_qty, status, archived_at, "
                "delivery_date, ship_date, remark) VALUES(?, ?, 'PCB-1', ?, ?, ?, ?, ?, ?, ?)",
                (po, model, qty, qty, status, archived_at, delivery, delivery, remark),
            ).lastrowid

    def add_draft(self, order_id):
        draft = db.replace_merge_draft(order_id=order_id, main_file_path="", main_file_mtime_ns="", main_loaded_at="")
        draft_dir = self.draft_root / f"draft_{draft['id']}"
        draft_dir.mkdir()
        file_path = draft_dir / f"order_{order_id}.xlsx"
        file_path.write_bytes(b"draft")
        db.replace_merge_draft_files(draft["id"], [{
            "bom_file_id": f"bom-{order_id}", "filename": file_path.name, "filepath": str(file_path),
        }])
        return draft["id"], draft_dir, file_path

    def add_order_data(self, order_id):
        with db.get_conn() as conn:
            conn.execute(
                "INSERT INTO order_supplements(order_id, part_number, supplement_qty) VALUES(?, 'PART-1', 5)",
                (order_id,),
            )
            conn.execute(
                "INSERT INTO decisions(order_id, part_number, decision) VALUES(?, 'PART-1', 'Shortage')",
                (order_id,),
            )
            rule_id = conn.execute(
                "INSERT INTO bom_substitution_rules(model, old_part_number, new_part_number) "
                "VALUES('MODEL-A', 'OLD-1', 'NEW-1')"
            ).lastrowid
            conn.execute(
                "INSERT INTO order_substitution_allocations(order_id, rule_id, old_qty, new_qty) VALUES(?, ?, 1, 2)",
                (order_id, rule_id),
            )

    def count(self, table, order_id):
        with db.get_conn() as conn:
            return conn.execute(f"SELECT COUNT(*) FROM {table} WHERE order_id=?", (order_id,)).fetchone()[0]

    def draft_file_count(self, draft_id):
        with db.get_conn() as conn:
            return conn.execute("SELECT COUNT(*) FROM merge_draft_files WHERE draft_id=?", (draft_id,)).fetchone()[0]

    def delete(self, order_id):
        return self.client.delete(f"/api/schedule/orders/{order_id}")

    def test_pending_delete_removes_row_and_logs(self):
        order_id = self.add()
        response = self.delete(order_id)
        self.assertEqual(response.status_code, 200, response.text)
        data = response.json()
        self.assertTrue(data["ok"])
        self.assertFalse(data["merged_draft_rebuilt"])
        self.assertFalse(data["merged_draft_stale"])
        self.assertIsNone(db.get_order(order_id))
        with db.get_conn() as conn:
            self.assertIsNone(conn.execute("SELECT 1 FROM orders WHERE id=?", (order_id,)).fetchone())
        rows = self.client.get("/api/schedule/rows").json()["rows"]
        self.assertFalse([r for r in rows if r.get("id") == order_id])
        logs = db.get_activity_logs_by_action("order_deleted")
        self.assertEqual(len(logs), 1)
        self.assertEqual(logs[0]["detail"], "刪除訂單 4500012345 (MODEL-A) 數量 100")

    def test_merged_with_draft_deletes_draft_files_and_own_data(self):
        order_id = self.add(status="merged")
        draft_id, draft_dir, file_path = self.add_draft(order_id)
        self.add_order_data(order_id)
        with patch.object(merge_drafts, "rebuild_merge_drafts") as rebuild:
            response = self.delete(order_id)
        self.assertEqual(response.status_code, 200, response.text)
        rebuild.assert_not_called()  # 沒有其他 active 副檔就不重建
        self.assertIsNone(db.get_order(order_id))
        self.assertIsNone(db.get_merge_draft(draft_id))
        self.assertEqual(self.draft_file_count(draft_id), 0)
        self.assertFalse(file_path.exists())
        self.assertFalse(draft_dir.exists())
        for table in ("merge_drafts", "order_supplements", "decisions", "order_substitution_allocations"):
            self.assertEqual(self.count(table, order_id), 0, table)
        self.assertEqual(response.json()["deleted"]["orders"], 1)

    def test_same_po_siblings_and_their_drafts_untouched(self):
        target = self.add(status="merged", po="4500099999", model="MODEL-A", qty=100)
        sibling = self.add(status="merged", po="4500099999", model="MODEL-B", qty=200,
                           delivery="2027-01-15", remark="別動")
        sibling_same_model = self.add(po="4500099999", model="MODEL-A", qty=300,
                                      delivery="2027-02-01", remark="同機種")
        self.add_draft(target)
        sib_draft_id, sib_dir, sib_file = self.add_draft(sibling)
        self.add_order_data(target)
        self.add_order_data(sibling)
        before = {oid: db.get_order(oid) for oid in (sibling, sibling_same_model)}

        with patch.object(merge_drafts, "rebuild_merge_drafts") as rebuild:
            response = self.delete(target)
        self.assertEqual(response.status_code, 200, response.text)
        data = response.json()
        self.assertTrue(data["merged_draft_rebuilt"])
        self.assertFalse(data["merged_draft_stale"])
        # 重建時已不含被刪的單
        rebuild.assert_called_once()
        self.assertEqual(rebuild.call_args[0][0], [sibling])

        self.assertIsNone(db.get_order(target))
        for oid, old in before.items():
            now = db.get_order(oid)
            for key in ("order_qty", "delivery_date", "ship_date", "remark", "status", "po_number", "model"):
                self.assertEqual(now[key], old[key], (oid, key))
        self.assertIsNotNone(db.get_merge_draft(sib_draft_id))
        self.assertEqual(self.draft_file_count(sib_draft_id), 1)
        self.assertTrue(sib_file.exists())
        self.assertTrue(sib_dir.exists())
        for table in ("order_supplements", "decisions", "order_substitution_allocations"):
            self.assertEqual(self.count(table, sibling), 1, table)

    def test_rebuild_failure_returns_stale_but_order_deleted(self):
        target = self.add(status="merged")
        other = self.add(status="merged", model="MODEL-B")
        self.add_draft(target)
        other_draft_id, _, _ = self.add_draft(other)
        # 測試環境沒有主檔，真正的 rebuild_merge_drafts 會失敗 → 回 stale
        response = self.delete(target)
        self.assertEqual(response.status_code, 200, response.text)
        data = response.json()
        self.assertTrue(data["merged_draft_stale"])
        self.assertFalse(data["merged_draft_rebuilt"])
        self.assertIsNone(db.get_order(target))
        self.assertEqual(self.count("merge_drafts", target), 0)
        self.assertIsNotNone(db.get_merge_draft(other_draft_id))
        self.assertIsNotNone(db.get_order(other))

    def test_dispatched_completed_cancelled_archived_rejected_and_unchanged(self):
        cases = [
            self.add(status="dispatched"),
            self.add(status="completed"),
            self.add(status="cancelled"),
            self.add(status="pending", archived_at="2026-11-11 09:00:00"),
            self.add(status="merged", archived_at="2026-11-11 09:00:00"),
        ]
        for order_id in cases:
            self.add_order_data(order_id)
        snapshots = {oid: db.get_order(oid) for oid in cases}
        for order_id in cases:
            with self.subTest(order_id=order_id):
                response = self.delete(order_id)
                self.assertEqual(response.status_code, 409)
                self.assertEqual(db.get_order(order_id), snapshots[order_id])
                for table in ("order_supplements", "decisions", "order_substitution_allocations"):
                    self.assertEqual(self.count(table, order_id), 1, table)
        self.assertEqual(db.get_activity_logs_by_action("order_deleted"), [])

    def test_order_with_dispatch_history_rejected(self):
        # 發料後又退回成 merged 的單：dispatch_sessions 是歷史紀錄，不准因刪單被 CASCADE 掉
        order_id = self.add(status="merged")
        with db.get_conn() as conn:
            conn.execute(
                "INSERT INTO dispatch_sessions(order_id, previous_status, dispatched_at, rolled_back_at) "
                "VALUES(?, 'merged', '2026-12-01', '2026-12-02')",
                (order_id,),
            )
        response = self.delete(order_id)
        self.assertEqual(response.status_code, 409)
        self.assertIsNotNone(db.get_order(order_id))
        self.assertEqual(self.count("dispatch_sessions", order_id), 1)

    def test_failure_mid_transaction_rolls_back_everything(self):
        order_id = self.add(status="merged")
        draft_id, draft_dir, file_path = self.add_draft(order_id)
        self.add_order_data(order_id)
        with db.get_conn() as conn:
            conn.execute(
                "CREATE TRIGGER test_block_order_delete BEFORE DELETE ON orders "
                "BEGIN SELECT RAISE(ABORT, 'boom'); END"
            )
        client = TestClient(app, raise_server_exceptions=False)
        response = client.delete(f"/api/schedule/orders/{order_id}")
        self.assertEqual(response.status_code, 500)
        self.assertIsNotNone(db.get_order(order_id))
        self.assertIsNotNone(db.get_merge_draft(draft_id))
        self.assertEqual(self.draft_file_count(draft_id), 1)
        self.assertTrue(file_path.exists())
        for table in ("order_supplements", "decisions", "order_substitution_allocations"):
            self.assertEqual(self.count(table, order_id), 1, table)
        self.assertEqual(db.get_activity_logs_by_action("order_deleted"), [])

    def test_not_found(self):
        response = self.delete(987654)
        self.assertEqual(response.status_code, 404)

    def test_requires_edit_auth(self):
        order_id = self.add()
        with patch.dict(os.environ):
            os.environ.pop("PYTEST_CURRENT_TEST", None)
            with patch("main.get_edit_auth_status", return_value=SimpleNamespace(authenticated=False)):
                response = self.delete(order_id)
        self.assertEqual(response.status_code, 403)
        self.assertEqual(response.json().get("code"), "edit_auth_required")
        self.assertIsNotNone(db.get_order(order_id))


if __name__ == "__main__":
    unittest.main()
