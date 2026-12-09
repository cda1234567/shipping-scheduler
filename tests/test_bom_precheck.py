"""ITEM 3（v2026.11.04.7）：批次扣帳前 BOM 預檢——任何一筆沒有網站 BOM 就整批不扣帳，並列出缺 BOM 的訂單 / 機種。"""
from __future__ import annotations

import os
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException
from fastapi.testclient import TestClient

import app.database as database
import app.routers.schedule as schedule_router
from main import app

ORDERS = {
    1: {"id": 1, "po_number": "PO-A", "model": "MODEL-A", "code": "A1", "status": "merged"},
    2: {"id": 2, "po_number": "PO-B", "model": "NOBOM", "code": "B1", "status": "merged"},
    3: {"id": 3, "po_number": "", "model": "EMPTY", "code": "C1", "status": "pending"},
}
BOM_FILES = {"MODEL-A": [{"id": 10, "model": "MODEL-A"}], "EMPTY": [{"id": 30, "model": "EMPTY"}]}
COMPONENTS = {10: [{"part_number": "P1"}], 30: []}


def patches():
    return [
        patch.object(schedule_router.db, "get_order", lambda oid: ORDERS.get(int(oid))),
        patch.object(schedule_router.db, "get_bom_files_by_models", lambda models: BOM_FILES.get(models[0], [])),
        patch.object(schedule_router.db, "get_bom_components", lambda fid: COMPONENTS.get(fid, [])),
    ]


class BomPrecheckTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYTEST_CURRENT_TEST", "1")
        cls.client = TestClient(app)

    def setUp(self):
        for p in patches():
            p.start()
            self.addCleanup(p.stop)

    def test_lists_orders_without_bom_or_components(self):
        missing = schedule_router._orders_missing_bom([1, 2, 3, 99])
        self.assertEqual([m["order_id"] for m in missing], [2, 3])
        self.assertEqual(missing[0]["model"], "NOBOM")

    def test_all_have_bom_passes(self):
        schedule_router._require_bom_for_all_orders([1])

    def test_message_lists_every_missing_order(self):
        with self.assertRaises(HTTPException) as cm:
            schedule_router._require_bom_for_all_orders([1, 2, 3])
        detail = cm.exception.detail
        self.assertEqual(cm.exception.status_code, 400)
        for needle in ("2 筆", "PO-B（機種 NOBOM）", "C1（機種 EMPTY）", "全部沒有扣帳"):
            self.assertIn(needle, detail)

    def test_batch_dispatch_deducts_nothing_when_any_missing(self):
        with patch.object(schedule_router, "_resolve_batch_dispatch_plan") as plan, \
                patch.object(schedule_router, "commit_dispatch_plan") as commit:
            r = self.client.post("/api/schedule/batch-dispatch", json={"order_ids": [1, 2]})
        self.assertEqual(r.status_code, 400)
        self.assertIn("PO-B", r.json()["detail"])
        plan.assert_not_called()
        commit.assert_not_called()

    def test_update_and_commit_drafts_refuses_before_starting_job(self):
        with patch.object(schedule_router, "_start_update_and_commit_drafts_job") as start:
            r = self.client.post("/api/schedule/update-and-commit-drafts", json={"order_ids": [3, 1]})
        self.assertEqual(r.status_code, 400)
        self.assertIn("C1（機種 EMPTY）", r.json()["detail"])
        start.assert_not_called()

    def test_commit_job_also_checks(self):
        with patch.object(schedule_router, "_apply_batch_draft_updates") as apply:
            with self.assertRaises(HTTPException):
                schedule_router._run_update_and_commit_drafts_job("job", {"order_ids": [1, 2]})
        apply.assert_not_called()

    def test_batch_merge_blocks_whole_batch_when_any_missing(self):
        # R-H4：批次 Merge 只要有一筆缺 BOM，整批不改狀態、不建副檔
        with patch.object(schedule_router.db, "batch_merge_orders") as merge, \
                patch.object(schedule_router.db, "replace_order_decisions") as clear_dec, \
                patch.object(schedule_router.db, "replace_order_supplements") as clear_sup, \
                patch.object(schedule_router, "rebuild_merge_drafts") as rebuild, \
                patch.object(schedule_router.db, "log_activity") as log_activity, \
                patch.object(schedule_router.db, "create_alert") as alert:
            r = self.client.post("/api/schedule/batch-merge", json={"order_ids": [1, 2, 3], "reset_stored": True})
        self.assertEqual(r.status_code, 400)
        detail = r.json()["detail"]
        for needle in ("2 筆", "PO-B（機種 NOBOM）", "C1（機種 EMPTY）", "全部沒有執行 Merge"):
            self.assertIn(needle, detail)
        self.assertNotIn("PO-A", detail)
        merge.assert_not_called()
        clear_dec.assert_not_called()
        clear_sup.assert_not_called()
        rebuild.assert_not_called()
        log_activity.assert_not_called()
        alert.assert_not_called()

    def test_batch_merge_all_have_bom_still_works(self):
        with patch.object(schedule_router.db, "batch_merge_orders") as merge, \
                patch.object(schedule_router, "rebuild_merge_drafts", return_value=[{"id": 7}]) as rebuild, \
                patch.object(schedule_router.db, "log_activity"), \
                patch.object(schedule_router.db, "create_alert"):
            r = self.client.post("/api/schedule/batch-merge", json={"order_ids": [1]})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json(), {"ok": True, "count": 1, "draft_count": 1})
        merge.assert_called_once_with([1])
        rebuild.assert_called_once_with([1])


class BatchMergeRealDbTests(unittest.TestCase):
    """R-H4 用真的 SQLite 驗證：缺 BOM 時沒有任何訂單改狀態、沒有建立 merge_drafts。"""

    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYTEST_CURRENT_TEST", "1")
        cls.client = TestClient(app)

    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        tmp_dir = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.enter_context(patch.object(database, "DB_PATH", tmp_dir / "test.db"))
        stack.enter_context(patch.object(database, "DATA_DIR", tmp_dir))
        database.init_db()

    def _add_order(self, po: str, model: str) -> int:
        with database.get_conn() as conn:
            return conn.execute(
                "INSERT INTO orders(po_number, model, order_qty, status, delivery_date) VALUES(?, ?, 10, 'pending', '2026-12-31')",
                (po, model),
            ).lastrowid

    def test_missing_bom_order_blocks_batch_and_writes_nothing(self):
        ids = [self._add_order(f"PO-{i}", model) for i, model in enumerate(["MODEL-OK", "TDA5-ZIF", "MODEL-OK"])]
        with patch.object(schedule_router.db, "get_bom_files_by_models",
                             lambda models: [{"id": "bom-ok"}] if models[0] == "MODEL-OK" else []), \
                patch.object(schedule_router.db, "get_bom_components",
                             lambda fid: [{"part_number": "P1"}] if fid == "bom-ok" else []):
            r = self.client.post("/api/schedule/batch-merge", json={"order_ids": ids})
        self.assertEqual(r.status_code, 400)
        self.assertIn("PO-1（機種 TDA5-ZIF）", r.json()["detail"])
        self.assertEqual([database.get_order(i)["status"] for i in ids], ["pending"] * 3)
        with database.get_conn() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM merge_drafts").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
