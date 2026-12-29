"""寫主檔後其他單的副檔 Excel 延後到下載時才產生（v2026.12.29.2）。"""
import json
import shutil
import tempfile
import threading
import unittest
import zipfile
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import openpyxl

from fastapi import HTTPException

from app import database as db
from app.models import BatchDispatchRequest, DecisionRequest
from app.routers import schedule
from app.services import merge_drafts
from app.services.dispatch_pipeline import DispatchContext, DispatchPlan, commit_dispatch_plan


class DeferredDraftFilesTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.directory = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(patch.object(db, "DB_PATH", self.directory / "test.db"))
        self.stack.enter_context(patch.object(db, "DATA_DIR", self.directory))
        self.stack.enter_context(patch.object(db, "_MERGE_DRAFT_FILE_FALLBACK_DIRS", (self.directory / "merge_drafts",)))
        self.stack.enter_context(patch.object(merge_drafts, "MERGE_DRAFT_DIR", self.directory / "merge_drafts"))
        # 公式快取重算要開 Excel / LibreOffice，跟這裡要驗的行為無關
        self.stack.enter_context(patch("app.services.workbook_recalc.refresh_saved_workbook_formula_cache", return_value=False))
        db.init_db()

        self.main_path = self.directory / "main.xlsx"
        self.write_main(100)
        db.set_setting("main_file_path", str(self.main_path))
        self.add_bom("bom-1")
        self.first = self.add_order("4500000001", 1)
        self.second = self.add_order("4500000002", 2)

    def write_main(self, stock):
        workbook = openpyxl.Workbook()
        workbook.active.append(["料號", "廠商", "MOQ", "品名", "", "", "", "結存"])
        workbook.active.append(["PART-1", "", 10, "電阻", None, None, None, stock])
        workbook.save(self.main_path)

    def add_bom(self, bom_id, qty_per_board=1, extra_part=""):
        path = self.directory / f"{bom_id}.xlsx"
        workbook = openpyxl.Workbook()
        for _ in range(4):
            workbook.active.append([None] * 8)
        parts = ["PART-1", extra_part] if extra_part else ["PART-1"]
        for part in parts:
            workbook.active.append([1, qty_per_board, part, "電阻", None, 60 * qty_per_board, None, None])
        workbook.save(path)
        db.save_bom_file({
            "id": bom_id, "filename": path.name, "filepath": str(path), "source_filename": path.name,
            "source_format": ".xlsx", "is_converted": False, "po_number": "", "model": "MODEL-A", "pcb": "",
            "group_model": "MODEL-A", "order_qty": 60, "uploaded_at": "2026-12-29T00:00:00",
            "components": [{"part_number": part, "description": "電阻", "qty_per_board": qty_per_board,
                            "needed_qty": 60 * qty_per_board, "prev_qty_cs": 0, "is_dash": 0,
                            "is_customer_supplied": 0} for part in parts],
        })

    def add_order(self, po, sort_order):
        with db.get_conn() as conn:
            return conn.execute(
                "INSERT INTO orders(po_number, model, order_qty, balance_qty, status, sort_order) "
                "VALUES(?, 'MODEL-A', 60, 60, 'merged', ?)", (po, sort_order),
            ).lastrowid

    def draft_id(self, order_id):
        return int(db.get_active_merge_draft_for_order(order_id)["id"])

    def defer(self):
        merge_drafts.rebuild_merge_drafts([self.first, self.second], write_files=False, sync_bom_files=False)

    def download(self, order_id, **kwargs):
        entries, _ = merge_drafts.collect_merge_draft_download(self.draft_id(order_id), **kwargs)
        return entries

    @staticmethod
    def cells(path):
        workbook = openpyxl.load_workbook(path)
        try:
            return [[cell.value for cell in row] for row in workbook.active.iter_rows()]
        finally:
            workbook.close()

    def test_deferred_download_has_same_content_as_eager_file(self):
        merge_drafts.rebuild_merge_drafts([self.first, self.second], sync_bom_files=False)
        eager = [self.cells(self.download(order_id)[0]["path"]) for order_id in (self.first, self.second)]
        self.assertNotEqual(eager[0], eager[1])  # 第二張單接續第一張的結存
        self.defer()
        self.assertEqual([self.cells(self.download(order_id)[0]["path"]) for order_id in (self.first, self.second)], eager)

    def test_old_file_is_removed_and_download_uses_new_numbers(self):
        merge_drafts.rebuild_merge_drafts([self.first, self.second], sync_bom_files=False)
        old_path = Path(self.download(self.second)[0]["path"])
        old = self.cells(old_path)
        self.write_main(500)
        self.defer()
        self.assertFalse(old_path.exists())
        detail = merge_drafts.get_draft_detail(self.draft_id(self.second))["draft"]
        self.assertEqual(detail["files"][0]["preview_rows"][0]["carry_over"], 440)  # 沒下載也看得到新數字
        self.assertNotEqual(self.cells(self.download(self.second)[0]["path"]), old)

    def test_commit_updates_remaining_orders_without_generating_excel(self):
        merge_drafts.rebuild_merge_drafts([self.first, self.second], sync_bom_files=False)
        plan = DispatchPlan(
            main_path=str(self.main_path),
            contexts=[DispatchContext(order=db.get_order(self.first), groups=[], all_components=[],
                                      draft={"id": self.draft_id(self.first)})],
            preview={},
            use_drafts=True,
        )

        def dispatch(*_args, **_kwargs):
            self.write_main(40)  # 第一張單扣掉 60
            return {"ok": True, "order_id": self.first, "merged_parts": 1}

        with patch.object(merge_drafts, "_write_draft_files") as write:
            commit_dispatch_plan(plan, backup_dir=str(self.directory), execute_dispatcher=dispatch,
                                 snapshot_refresher=lambda _path: 0)
        write.assert_not_called()
        self.assertIsNone(db.get_active_merge_draft_for_order(self.first))
        detail = merge_drafts.get_draft_detail(self.draft_id(self.second))["draft"]
        self.assertEqual(detail["files"][0]["preview_rows"][0]["carry_over"], 40)
        self.assertEqual(len(self.download(self.second)), 1)

    def test_file_id_shown_before_download_still_works(self):
        self.defer()
        file_id = int(db.get_merge_draft_files(self.draft_id(self.first))[0]["id"])
        self.assertEqual(len(self.download(self.first, file_id=file_id)), 1)
        self.assertEqual(int(db.get_merge_draft_files(self.draft_id(self.first))[0]["id"]), file_id)

    def test_only_requested_draft_is_generated_and_only_once(self):
        self.defer()
        with patch.object(merge_drafts, "_write_draft_files", wraps=merge_drafts._write_draft_files) as write:
            merge_drafts.collect_selected_merge_drafts_download([self.first])
            merge_drafts.collect_selected_merge_drafts_download([self.first])
        self.assertEqual([call.args[0] for call in write.call_args_list], [self.draft_id(self.first)])
        self.assertEqual(db.get_merge_draft_files(self.draft_id(self.second))[0]["filepath"], "")

    def test_concurrent_downloads_generate_once(self):
        self.defer()
        barrier = threading.Barrier(2)

        def work():
            barrier.wait()
            return self.download(self.first)[0]["path"]

        with patch.object(merge_drafts, "_write_draft_files", wraps=merge_drafts._write_draft_files) as write, \
                ThreadPoolExecutor(2) as pool:
            paths = [future.result() for future in [pool.submit(work), pool.submit(work)]]
        self.assertEqual(write.call_count, 1)
        self.assertEqual(paths[0], paths[1])

    def test_main_written_during_batch_download_still_gives_all_latest_files(self):
        self.defer()
        calls = []

        def collect():
            result = merge_drafts.collect_selected_merge_drafts_download([self.first, self.second])
            if not calls:  # 檔案剛產好、還沒打包時有人寫主檔
                self.write_main(500)
                self.defer()
            calls.append(1)
            return result

        info = merge_drafts.build_draft_download_file(collect, self.directory / "job")
        with zipfile.ZipFile(info["path"]) as archive:
            names = archive.namelist()
            archive.extractall(self.directory / "out")
        self.assertEqual(len(names), 2)
        latest = self.cells(self.download(self.second)[0]["path"])
        self.assertIn(latest, [self.cells(self.directory / "out" / name) for name in names])

    def test_restored_database_does_not_use_newer_bom_copy(self):
        self.defer()
        draft_id = self.draft_id(self.first)
        old_plans = db.get_pending_merge_draft_file_plans(draft_id)
        self.add_bom("bom-1", qty_per_board=2)
        self.defer()
        latest_plans = db.get_pending_merge_draft_file_plans(draft_id)
        self.assertNotEqual(old_plans[0]["source_snapshot"], latest_plans[0]["source_snapshot"])

    def test_failed_generation_can_be_retried(self):
        self.defer()
        with patch.object(merge_drafts, "_write_draft_files", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                self.download(self.first)
        self.assertEqual(len(self.download(self.first)), 1)

    def eager_then_defer(self, order_id):
        merge_drafts.rebuild_merge_drafts([self.first, self.second], sync_bom_files=False)
        expected = self.cells(self.download(order_id)[0]["path"])
        self.defer()
        return expected

    def test_bom_changed_after_defer_does_not_mix_numbers(self):
        expected = self.eager_then_defer(self.second)
        self.add_bom("bom-1", qty_per_board=2, extra_part="PART-2")  # 網站編輯／重新上傳都沿用同一個 id
        self.assertEqual(self.cells(self.download(self.second)[0]["path"]), expected)
        # 重新儲存後才套用新 BOM，且整份一致
        merge_drafts.rebuild_merge_drafts([self.first], sync_bom_files=False)
        self.assertNotEqual(self.cells(self.download(self.second)[0]["path"]), expected)

    def delete_bom(self):
        (self.directory / "bom-1.xlsx").unlink()
        with db.get_conn() as conn:
            conn.execute("DELETE FROM bom_files WHERE id='bom-1'")

    def test_bom_deleted_after_defer_keeps_all_orders_downloadable(self):
        expected = self.eager_then_defer(self.second)
        self.delete_bom()
        entries, _ = merge_drafts.collect_selected_merge_drafts_download([self.first, self.second])
        self.assertEqual(len(entries), 2)
        self.assertEqual(self.cells(entries[1]["path"]), expected)

    def test_committed_order_downloadable_after_bom_deleted(self):
        expected = self.eager_then_defer(self.first)
        draft_id = self.draft_id(self.first)
        db.mark_merge_draft_committed(draft_id)
        self.delete_bom()
        entries, _ = merge_drafts.collect_merge_draft_download(draft_id)
        self.assertEqual(self.cells(entries[0]["path"]), expected)

    def test_missing_files_after_database_restore_are_recalculated(self):
        for write_files in (True, False):  # 備份當時已產生／尚未產生
            with self.subTest(write_files=write_files):
                merge_drafts.rebuild_merge_drafts([self.first], write_files=write_files, sync_bom_files=False)
                shutil.rmtree(self.directory / "merge_drafts" / f"draft_{self.draft_id(self.first)}")
                self.assertTrue(Path(self.download(self.first)[0]["path"]).is_file())

    def test_missing_file_is_not_replaced_by_same_named_file_of_another_order(self):
        root = self.directory / "merge_drafts"
        (root / "draft_2").mkdir(parents=True)
        (root / "draft_2" / "01_same.xlsx").write_bytes(b"other order")
        old_path = "/app/data/merge_drafts/draft_1/01_same.xlsx"
        self.assertEqual(db.resolve_managed_path(old_path, fallback_dirs=(root,), recursive=True), old_path)
        (root / "draft_1").mkdir()
        (root / "draft_1" / "01_same.xlsx").write_bytes(b"own")
        self.assertEqual(db.resolve_managed_path(old_path, fallback_dirs=(root,), recursive=True),
                         str(root / "draft_1" / "01_same.xlsx"))

    def test_slow_save_cannot_overwrite_newer_result(self):
        read_done, main_written = threading.Event(), threading.Event()
        real = merge_drafts._build_running_stock

        def slow_read(path):
            stock = real(path)
            if threading.current_thread().name.startswith("save"):
                read_done.set()
                main_written.wait(5)
            return stock

        with patch.object(merge_drafts, "_build_running_stock", side_effect=slow_read), \
                ThreadPoolExecutor(1, "save") as save, ThreadPoolExecutor(1, "commit") as commit:
            saving = save.submit(merge_drafts.rebuild_merge_drafts, [self.first], sync_bom_files=False)
            self.assertTrue(read_done.wait(5))
            self.write_main(500)
            committing = commit.submit(self.defer)
            main_written.set()
            saving.result(30)
            committing.result(30)
        detail = merge_drafts.get_draft_detail(self.draft_id(self.second))["draft"]
        self.assertEqual(detail["files"][0]["preview_rows"][0]["carry_over"], 440)

    def commit_first_while_someone_saves(self, status_when_saving):
        """寫主檔途中有人儲存副檔：剛發料那張單的副檔不能被刪、也不能重複扣料。"""
        expected = self.eager_then_defer(self.first)
        draft_id = self.draft_id(self.first)
        saving = []

        def dispatch(*_args, **_kwargs):
            self.write_main(40)  # 第一張單扣掉 60
            db.update_order(self.first, status=status_when_saving)
            # 給儲存足夠時間跑完；沒被擋住就會動到寫到一半的單
            saving.append(pool.submit(merge_drafts.rebuild_merge_drafts, [self.second], sync_bom_files=False))
            wait(saving, timeout=2)
            db.update_order(self.first, status="dispatched")
            return {"ok": True, "order_id": self.first, "merged_parts": 1}

        plan = DispatchPlan(
            main_path=str(self.main_path),
            contexts=[DispatchContext(order=db.get_order(self.first), groups=[], all_components=[],
                                      draft={"id": draft_id})],
            preview={},
            use_drafts=True,
        )
        with ThreadPoolExecutor(1) as pool:
            commit_dispatch_plan(plan, backup_dir=str(self.directory), execute_dispatcher=dispatch,
                                 snapshot_refresher=lambda _path: 0)
            saving[0].result(30)

        self.assertEqual((db.get_merge_draft(draft_id) or {}).get("status"), "committed")
        entries, _ = merge_drafts.collect_merge_draft_download(draft_id)
        self.assertEqual(self.cells(entries[0]["path"]), expected)
        detail = merge_drafts.get_draft_detail(self.draft_id(self.second))["draft"]
        self.assertEqual(detail["files"][0]["preview_rows"][0]["carry_over"], 40)

    def test_save_after_main_saved_does_not_deduct_twice(self):
        self.commit_first_while_someone_saves("merged")

    def test_save_after_order_dispatched_does_not_delete_draft(self):
        self.commit_first_while_someone_saves("dispatched")

    def assert_request_waits_and_is_rejected(self, make_request):
        """寫主檔進行中送出的請求要等它完成；那張單已發料就拒絕，什麼都不改。"""
        self.defer()
        draft_id = self.draft_id(self.first)
        db.replace_order_supplements([self.first], {self.first: {"PART-1": 7}})
        with ThreadPoolExecutor(1) as pool:
            with merge_drafts._DRAFT_FILES_LOCK:  # 寫主檔進行中
                waiting = pool.submit(make_request(draft_id))
                self.assertFalse(wait([waiting], timeout=1).done)
                db.update_order(self.first, status="dispatched")
                db.mark_merge_draft_committed(draft_id)
            with self.assertRaises(HTTPException):
                waiting.result(30)
        self.assertEqual((db.get_merge_draft(draft_id) or {}).get("status"), "committed")
        self.assertEqual((db.get_order(self.first) or {}).get("status"), "dispatched")
        self.assertEqual(db.get_order_supplements([self.first])[self.first], {"PART-1": 7})

    def test_batch_save_waits_for_main_write(self):
        self.assert_request_waits_and_is_rejected(lambda _draft_id: lambda: schedule._apply_batch_draft_updates(
            BatchDispatchRequest(order_ids=[self.first], order_supplements={self.first: {"PART-1": 99}})))

    def test_single_save_waits_for_main_write(self):
        self.assert_request_waits_and_is_rejected(lambda draft_id: lambda: schedule.update_schedule_draft(
            draft_id, DecisionRequest(supplements={"PART-1": 99})))

    def test_delete_draft_waits_for_main_write(self):
        self.assert_request_waits_and_is_rejected(lambda draft_id: lambda: schedule.delete_schedule_draft(draft_id))

    def test_delete_order_waits_for_main_write(self):
        self.assert_request_waits_and_is_rejected(lambda _draft_id: lambda: schedule.delete_order(self.first))

    def test_old_database_gets_new_column(self):
        with db.get_conn() as conn:
            conn.execute("ALTER TABLE merge_drafts DROP COLUMN pending_file_plans_json")
        db.init_db()
        self.defer()
        self.assertEqual(len(self.download(self.first)), 1)

    def test_deleting_deferred_draft_does_not_touch_other_paths(self):
        self.defer()
        merge_drafts._cleanup_draft_files(self.draft_id(self.first))

    def test_pending_plans_not_exposed_in_active_drafts(self):
        self.defer()
        self.assertNotIn("pending_file_plans_json", json.dumps(db.get_active_merge_drafts(), default=str))


if __name__ == "__main__":
    unittest.main()
