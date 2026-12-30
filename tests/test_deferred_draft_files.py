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
from app.routers import defectives, main_file, schedule
from app.services import main_file_lock, merge_drafts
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

    def test_cancel_during_main_write_raises_alert_instead_of_cancelling(self):
        self.defer()
        with ThreadPoolExecutor(1) as pool:
            with merge_drafts._DRAFT_FILES_LOCK:  # 寫主檔進行中
                waiting = pool.submit(schedule.cancel_order, self.first)
                self.assertFalse(wait([waiting], timeout=1).done)
                db.update_order(self.first, status="dispatched")
            self.assertTrue(waiting.result(30)["alert"])
        self.assertEqual(db.get_order(self.first)["status"], "dispatched")

    def test_shortage_settings_wait_for_main_write(self):
        self.assert_request_waits_and_is_rejected(lambda _draft_id: lambda: schedule.update_schedule_shortage_settings(
            BatchDispatchRequest(order_ids=[self.first], order_supplements={self.first: {"PART-1": 99}})))

    def draft_plan(self):
        return DispatchPlan(
            main_path=str(self.main_path),
            contexts=[DispatchContext(order=db.get_order(self.first), groups=[], all_components=[],
                                      draft=db.get_merge_draft(self.draft_id(self.first)))],
            preview={},
            use_drafts=True,
        )

    def test_same_order_submitted_twice_is_written_once(self):
        self.defer()
        plans = [self.draft_plan(), self.draft_plan()]  # 兩個請求都在寫入前就準備好了
        writes = []

        def dispatch(*_args, **_kwargs):
            writes.append(1)
            db.update_order(self.first, status="dispatched")
            return {"ok": True, "order_id": self.first, "merged_parts": 1}

        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(commit_dispatch_plan, plan, backup_dir=str(self.directory), execute_dispatcher=dispatch,
                                snapshot_refresher=lambda _path: 0) for plan in plans]
            errors = [job.exception(30) for job in jobs]
        self.assertEqual(len(writes), 1)
        self.assertEqual([getattr(error, "status_code", None) for error in errors if error], [409])

    def test_order_cancelled_while_waiting_is_not_written(self):
        self.defer()
        plan = self.draft_plan()
        db.update_order(self.first, status="cancelled")
        with self.assertRaises(HTTPException):
            commit_dispatch_plan(plan, backup_dir=str(self.directory), execute_dispatcher=lambda *a, **k: self.fail("不可寫入"))

    def change_main_during_write(self, request):
        """寫主檔讀檔到存檔之間送出的修改，要排隊；兩邊的內容都要留在主檔。"""
        with ThreadPoolExecutor(1) as pool, patch.object(main_file, "BACKUP_DIR", self.directory / "backups"), \
                patch.object(defectives, "BACKUP_DIR", self.directory / "backups"):
            with main_file_lock._MAIN_FILE_WRITE_LOCK:
                workbook = openpyxl.load_workbook(self.main_path)
                waiting = pool.submit(request)
                self.assertFalse(wait([waiting], timeout=1).done)
                for row, value in ((1, "1-1"), (2, 5)):
                    workbook.active.cell(row=row, column=9, value=value)
                workbook.save(self.main_path)
            waiting.result(30)
        cells = self.cells(self.main_path)
        self.assertEqual([cells[0][8], cells[1][8]], ["1-1", 5])
        return cells

    def assert_count_started_while_waiting_blocks(self, request):
        """排隊等主檔時有人開始盤點，輪到時不能再寫。"""
        before = self.main_path.read_bytes()
        with ThreadPoolExecutor(1) as pool, patch.object(main_file, "BACKUP_DIR", self.directory / "backups"), \
                patch.object(defectives, "BACKUP_DIR", self.directory / "backups"), \
                patch.object(schedule, "BACKUP_DIR", self.directory / "backups"):
            with main_file_lock._MAIN_FILE_WRITE_LOCK:
                waiting = pool.submit(request)
                self.assertFalse(wait([waiting], timeout=0.5).done)
                db.start_inventory_count_session(cutoff_at="2026-12-29")
            error = waiting.exception(30)
        self.assertEqual(getattr(error, "status_code", None), 423, error)
        self.assertIn("盤點進行中", error.detail)
        self.assertEqual(self.main_path.read_bytes(), before)

    def test_count_blocks_waiting_supplement(self):
        from app.models import SupplementPartRequest
        self.assert_count_started_while_waiting_blocks(lambda: schedule.supplement_part(
            SupplementPartRequest(part_number="PART-1", supplement_qty=5)))

    def test_count_blocks_waiting_cell_edit(self):
        self.assert_count_started_while_waiting_blocks(lambda: main_file.edit_main_cell(
            main_file.EditCellRequest(row=2, col=4, value="x")))

    def test_count_blocks_waiting_defective(self):
        from app.models import DefectiveImportConfirmRequest
        self.assert_count_started_while_waiting_blocks(lambda: defectives.confirm_defectives(DefectiveImportConfirmRequest(
            source_filename="x.xlsx", items=[{"source_row": 5, "part_number": "PART-1", "defective_qty": 3}])))

    def test_count_blocks_waiting_dispatch(self):
        self.defer()
        plan = self.draft_plan()
        self.assert_count_started_while_waiting_blocks(lambda: commit_dispatch_plan(
            plan, backup_dir=str(self.directory), execute_dispatcher=lambda *a, **k: self.fail("不可寫入")))
        self.assertEqual(db.get_order(self.first)["status"], "merged")

    def test_write_already_started_finishes_when_count_starts(self):
        from app.services.inventory_count_lock import main_file_write_unless_counting
        inner = main_file_write_unless_counting(lambda: "done")

        @main_file_write_unless_counting
        def outer():
            db.start_inventory_count_session(cutoff_at="2026-12-29")
            return inner()  # 同一筆寫入的後半段（例如失敗後還原）不能被擋

        self.assertEqual(outer(), "done")
        with self.assertRaises(HTTPException):
            inner()

    def test_cell_edit_does_not_erase_main_write(self):
        cells = self.change_main_during_write(lambda: main_file.edit_main_cell(main_file.EditCellRequest(
            row=2, col=4, value="新品名", expected_part="PART-1", expected_headers={1: "料號", 4: "品名"})))
        self.assertEqual(cells[1][3], "新品名")

    def test_defective_deduction_does_not_erase_main_write(self):
        from app.models import DefectiveImportConfirmRequest
        cells = self.change_main_during_write(lambda: defectives.confirm_defectives(DefectiveImportConfirmRequest(
            source_filename="x.xlsx", items=[{"source_row": 5, "part_number": "PART-1", "defective_qty": 3}])))
        self.assertIn("不良品扣帳", cells[0])

    def edit(self, row, col, value, **expected):
        with patch.object(main_file, "BACKUP_DIR", self.directory / "backups"):
            return main_file.edit_main_cell(main_file.EditCellRequest(row=row, col=col, value=value, **expected))

    def test_cell_edit_is_rejected_when_column_moved(self):
        before = self.main_path.read_bytes()
        # 第 4 欄標題相同、但左邊的欄變了，也代表指到別批
        for expected in ({"expected_headers": {4: "廠商"}}, {"expected_headers": {2: "1-1", 4: "品名"}},
                         {"expected_part": "PART-9"}):
            with self.subTest(expected), self.assertRaises(HTTPException) as caught:
                self.edit(2, 4, "x", **expected)
            self.assertEqual(caught.exception.status_code, 409)
        self.assertEqual(self.main_path.read_bytes(), before)

    def test_cell_edit_accepts_what_the_preview_shows(self):
        import datetime
        from openpyxl.worksheet.formula import ArrayFormula
        from app.services.main_preview import read_live_main_preview
        workbook = openpyxl.load_workbook(self.main_path)
        headers = [datetime.datetime(2026, 12, 29), "2026/12/29", "0045001234", "1E5", "10%", 0.25, "1.0", True,
                   "a\nb", 4500059234, "=1+1", ArrayFormula("T1", "=1+1")]
        for col, value in enumerate(headers, 9):
            workbook.active.cell(row=1, column=col, value=value)
        workbook.active.cell(row=1, column=14).number_format = "0%"
        workbook.active.cell(row=3, column=1, value="00123")
        workbook.save(self.main_path)
        with patch("app.services.main_preview.MAIN_PREVIEW_CACHE_DIR", self.directory / "cache"):
            rows = read_live_main_preview(str(self.main_path))["sheet"]["rows"]
        shown = {cell["col"]: cell["value"] for cell in rows[0]["cells"]}
        self.assertTrue(self.edit(3, 21, "5", expected_part="00123", expected_headers=shown)["ok"])

    def test_readers_never_see_half_written_main_file(self):
        from app.services import main_negative_format, merge_to_main
        from app.services.main_reader import update_vendor
        real = main_negative_format.save_main_workbook

        def save(workbook, path):
            self.assertNotEqual(Path(path), self.main_path)  # 只能寫暫存檔，再一次替換
            real(workbook, path)

        with patch.object(merge_to_main, "save_main_workbook", side_effect=save) as saved:
            self.edit(2, 4, "x")
            update_vendor(str(self.main_path), "PART-1", "V")
            defectives.deduct_defectives_from_main(str(self.main_path), [{"part_number": "PART-1", "defective_qty": 1}])
        self.assertEqual(saved.call_count, 3)

    def test_every_main_file_endpoint_waits_for_main_write_without_blocking_the_site(self):
        import inspect
        from unittest.mock import MagicMock
        endpoints = {
            main_file.edit_main_cell: 1, main_file.upload_main_file: 1, main_file.set_snapshot: 0,
            defectives.confirm_defectives: 1, defectives.import_defectives: 1, defectives.add_item_to_batch: 2,
            defectives.create_model_overrun: 1, defectives.confirm_overrun_detail_import: 1,
            defectives.import_overrun_detail: 1, defectives.replay_after_rollback: 1, defectives.delete_batch: 1,
        }
        for endpoint in (*endpoints, main_file.rollover_to_new_main_file, main_file.update_main_vendor):
            self.assertFalse(inspect.iscoroutinefunction(endpoint), endpoint.__name__)
        db.set_setting("main_file_path", "")  # 放行後會因為沒有主檔 / 假參數而失敗，不會真的寫入
        with ThreadPoolExecutor(len(endpoints)) as pool:
            with main_file_lock._MAIN_FILE_WRITE_LOCK:
                jobs = {pool.submit(endpoint, *[MagicMock()] * count): endpoint.__name__
                        for endpoint, count in endpoints.items()}
                done = wait(jobs, timeout=1).done
                self.assertEqual([jobs[job] for job in done], [])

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
