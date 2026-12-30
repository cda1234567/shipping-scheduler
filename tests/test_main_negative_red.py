from __future__ import annotations

import io
import os
import re
import tempfile
import unittest
import zipfile
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import openpyxl
from fastapi.testclient import TestClient
from openpyxl.comments import Comment
from openpyxl.formatting.rule import CellIsRule
from openpyxl.styles import Font, PatternFill
from openpyxl.worksheet.datavalidation import DataValidation

from app.services.main_negative_format import (
    apply_main_negative_red,
    find_negative_red_ranges,
    save_main_workbook,
)
from main import app


def _build_main(path: Path) -> None:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "2026"
    ws.append(["料號", "廠商", "MOQ", "期初", "12-4", "4500059032", "T356"])
    ws.append(["EC-1", "Vendor", -1, 10, -5, 0, 3])
    ws.append(["EC-2", "Vendor", 100, -2.5, "-7", None, 8])
    ws["E2"].fill = PatternFill(fill_type="solid", fgColor="FFC7CE")
    ws["E2"].font = Font(bold=True)
    ws["A2"].comment = Comment("inventory-count-boundary", "system")
    ws["E3"].comment = Comment("dispatch-precise-rollback", "system")
    ws.freeze_panes = "D2"
    ws.column_dimensions["A"].width = 22
    ws.row_dimensions[2].height = 30
    ws.conditional_formatting.add(
        "G2:G3",
        CellIsRule(operator="greaterThan", formula=["5"], fill=PatternFill(fill_type="solid", fgColor="FFFF00")),
    )
    dv = DataValidation(type="list", formula1='"A,B"')
    dv.add("B2:B3")
    ws.add_data_validation(dv)
    second = wb.create_sheet("第二頁")
    second["A1"] = "保留"
    wb.save(path)
    wb.close()


def _cf_summary(ws) -> list[tuple[str, str, str | None]]:
    return [
        (str(cf.sqref), rule.type, getattr(rule, "operator", None))
        for cf in ws.conditional_formatting
        for rule in cf.rules
    ]


class MainNegativeRedTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYTEST_CURRENT_TEST", "1")
        cls.client = TestClient(app)

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.main_path = Path(self._tmp.name) / "main.xlsx"
        _build_main(self.main_path)

    def tearDown(self):
        self._tmp.cleanup()

    def _fake_setting(self, key, default=""):
        return {
            "main_file_path": str(self.main_path),
            "main_filename": "main.xlsx",
            "main_loaded_at": "2026-11-13T12:00:00",
        }.get(key, default)

    def _save_round(self, mutate=None) -> None:
        wb = openpyxl.load_workbook(self.main_path)
        if mutate:
            mutate(wb.worksheets[0])
        save_main_workbook(wb, self.main_path)
        wb.close()

    def test_save_adds_single_rule_covering_d2_to_last_cell(self):
        self._save_round()
        wb = openpyxl.load_workbook(self.main_path)
        ws = wb.worksheets[0]
        self.assertEqual(find_negative_red_ranges(ws), ["D2:G3"])
        rule = next(r for cf in ws.conditional_formatting for r in cf.rules if r.type == "cellIs" and r.operator == "lessThan")
        self.assertEqual(rule.formula, ["0"])
        self.assertTrue(str(rule.dxf.font.color.rgb).upper().endswith("FF0000"))
        # 儲存格自身樣式不變
        self.assertEqual(ws["E2"].fill.fgColor.rgb, "00FFC7CE")
        self.assertTrue(ws["E2"].font.bold)
        self.assertNotEqual(getattr(ws["D3"].font.color, "rgb", None), "00FF0000")
        wb.close()

    def test_repeated_saves_do_not_accumulate_and_range_follows_columns(self):
        for _ in range(3):
            self._save_round()
        wb = openpyxl.load_workbook(self.main_path)
        self.assertEqual(find_negative_red_ranges(wb.worksheets[0]), ["D2:G3"])
        dxf_count = len(wb._differential_styles.styles)
        wb.close()

        def grow(ws):
            ws.cell(row=5, column=10, value=-1)

        self._save_round(grow)
        self._save_round()
        wb = openpyxl.load_workbook(self.main_path)
        ws = wb.worksheets[0]
        self.assertEqual(find_negative_red_ranges(ws), ["D2:J5"])
        # 既有的其他條件式格式保留，且只多我們這一條
        self.assertEqual(_cf_summary(ws), [("G2:G3", "cellIs", "greaterThan"), ("D2:J5", "cellIs", "lessThan")])
        self.assertEqual(len(wb._differential_styles.styles), dxf_count)
        wb.close()

    def test_save_preserves_comments_freeze_validation_dimensions_and_second_sheet(self):
        self._save_round()
        self._save_round()
        wb = openpyxl.load_workbook(self.main_path)
        ws = wb.worksheets[0]
        self.assertEqual(ws["A2"].comment.text, "inventory-count-boundary")
        self.assertEqual(ws["E3"].comment.text, "dispatch-precise-rollback")
        self.assertEqual(ws.freeze_panes, "D2")
        self.assertEqual(ws.column_dimensions["A"].width, 22)
        self.assertEqual(ws.row_dimensions[2].height, 30)
        self.assertEqual(len(ws.data_validations.dataValidation), 1)
        self.assertEqual(str(ws.data_validations.dataValidation[0].sqref), "B2:B3")
        self.assertEqual(wb.sheetnames, ["2026", "第二頁"])
        self.assertEqual(wb["第二頁"]["A1"].value, "保留")
        self.assertEqual(find_negative_red_ranges(wb["第二頁"]), [])
        wb.close()

    def test_apply_is_noop_when_rule_is_current(self):
        wb = openpyxl.load_workbook(self.main_path)
        self.assertTrue(apply_main_negative_red(wb))
        self.assertFalse(apply_main_negative_red(wb))
        self.assertEqual(find_negative_red_ranges(wb.worksheets[0]), ["D2:G3"])
        wb.close()

    def test_edit_main_cell_saves_with_rule(self):
        with patch("app.routers.main_file.db.get_setting", side_effect=self._fake_setting), \
             patch("app.routers.main_file.backup_main_file"):
            response = self.client.patch("/api/main-file/cell", json={"row": 3, "col": 7, "value": "-9"})
        self.assertEqual(response.status_code, 200, response.text)
        wb = openpyxl.load_workbook(self.main_path)
        self.assertEqual(wb.worksheets[0]["G3"].value, -9)
        self.assertEqual(find_negative_red_ranges(wb.worksheets[0]), ["D2:G3"])
        self.assertEqual(wb.worksheets[0]["A2"].comment.text, "inventory-count-boundary")
        wb.close()

    def test_download_includes_rule_without_touching_disk_file(self):
        before = self.main_path.read_bytes()
        with patch("app.routers.main_file.db.get_setting", side_effect=self._fake_setting):
            response = self.client.get("/api/main-file/download")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.main_path.read_bytes(), before)

        wb = openpyxl.load_workbook(io.BytesIO(response.content))
        ws = wb.worksheets[0]
        self.assertEqual(find_negative_red_ranges(ws), ["D2:G3"])
        self.assertEqual(ws["A2"].comment.text, "inventory-count-boundary")
        self.assertEqual(ws.freeze_panes, "D2")
        self.assertEqual(wb.sheetnames, ["2026", "第二頁"])
        wb.close()

    def test_download_of_already_formatted_file_sends_original_bytes(self):
        self._save_round()
        saved = self.main_path.read_bytes()
        with patch("app.routers.main_file.db.get_setting", side_effect=self._fake_setting):
            response = self.client.get("/api/main-file/download")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content, saved)

    def test_preview_marks_only_negative_numbers(self):
        with patch("app.routers.main_file.db.get_setting", side_effect=self._fake_setting), \
             patch("app.services.main_preview.MAIN_PREVIEW_CACHE_DIR", Path(self._tmp.name) / "cache"):
            response = self.client.get("/api/main-file/preview")
        self.assertEqual(response.status_code, 200)
        sheet = response.json()["sheet"]
        flagged = {
            (row["index"], cell["col"])
            for row in sheet["rows"]
            for cell in row["cells"]
            if cell.get("negative")
        }
        # C2=-1、E2=-5、D3=-2.5 是負數；0、正數、文字 "-7" 不標
        self.assertEqual(flagged, {(2, 3), (2, 5), (3, 4)})
        # 原本的背景與粗體樣式不受影響
        e2 = next(cell for cell in sheet["rows"][1]["cells"] if cell["col"] == 5)
        style = sheet["styles"][e2["style_id"]]
        self.assertEqual(style.get("background"), "#FFC7CE")
        self.assertTrue(style.get("bold"))
        self.assertNotIn("color", style)

    def test_preview_drops_negative_after_value_fixed_to_non_negative(self):
        cache_dir = Path(self._tmp.name) / "cache"

        def flagged():
            with patch("app.routers.main_file.db.get_setting", side_effect=self._fake_setting), \
                 patch("app.services.main_preview.MAIN_PREVIEW_CACHE_DIR", cache_dir):
                response = self.client.get("/api/main-file/preview?compact=1")
            self.assertEqual(response.status_code, 200)
            return {
                (row["index"], cell["col"])
                for row in response.json()["sheet"]["rows"]
                for cell in row["cells"]
                if cell.get("negative")
            }

        self.assertIn((2, 5), flagged())

        def fix(ws):
            ws["E2"] = 100   # -5 補到正數
            ws["D3"] = 0     # -2.5 補到 0
        before_ns = self.main_path.stat().st_mtime_ns
        self._save_round(fix)
        os.utime(self.main_path, ns=(1, max(self.main_path.stat().st_mtime_ns, before_ns) + 10**9))
        self.assertEqual(flagged(), {(2, 3)})

    def test_edit_cell_negative_to_positive_clears_negative_flag(self):
        with patch("app.routers.main_file.db.get_setting", side_effect=self._fake_setting), \
             patch("app.routers.main_file.backup_main_file"), \
             patch("app.services.main_preview.MAIN_PREVIEW_CACHE_DIR", Path(self._tmp.name) / "cache"):
            response = self.client.patch("/api/main-file/cell", json={"row": 2, "col": 5, "value": "8"})
            self.assertEqual(response.status_code, 200, response.text)
            body = response.json()
            stat = self.main_path.stat()
            # 存檔回應帶主檔新版本，前端可直接更新 freshness
            self.assertEqual(body["mtime_ns"], stat.st_mtime_ns)
            self.assertEqual(body["file_size"], stat.st_size)
            meta = self.client.get("/api/main-file/preview?meta=1").json()
            self.assertEqual((meta["mtime_ns"], meta["file_size"]), (body["mtime_ns"], body["file_size"]))
            preview = self.client.get("/api/main-file/preview").json()
        e2 = next(c for c in preview["sheet"]["rows"][1]["cells"] if c["col"] == 5)
        self.assertNotIn("negative", e2)
        self.assertEqual(preview["mtime_ns"], body["mtime_ns"])

    def test_saved_and_downloaded_non_negative_cells_have_no_red_font(self):
        def fix(ws):
            ws["E2"] = 100
        self._save_round(fix)
        with patch("app.routers.main_file.db.get_setting", side_effect=self._fake_setting):
            response = self.client.get("/api/main-file/download")
        self.assertEqual(response.status_code, 200)
        for wb in (openpyxl.load_workbook(self.main_path), openpyxl.load_workbook(io.BytesIO(response.content))):
            ws = wb.worksheets[0]
            for row in ws.iter_rows():
                for cell in row:
                    # 紅字只靠條件式格式，任何儲存格自身 font 都不寫死紅字（含已補正的 E2）
                    rgb = str(getattr(cell.font.color, "rgb", "") or "").upper()
                    self.assertFalse(rgb.endswith("FF0000"), f"{cell.coordinate} font={rgb}")
            self.assertTrue(ws["E2"].font.bold)
            self.assertEqual(find_negative_red_ranges(ws), ["D2:G3"])
            wb.close()

    def test_frontend_font_color_follows_current_value(self):
        source = (Path(__file__).resolve().parents[1] / "static" / "modules" / "main_preview_v2.js").read_text(encoding="utf-8")
        self.assertIn('const NEGATIVE_FONT_COLOR = "#FF0000";', source)
        self.assertIn('const NORMAL_FONT_COLOR = "#000000";', source)
        # 共用判斷：<0 紅字，其餘明確黑字；解析時去掉千分位逗號
        self.assertIn("function fontColorForValue(value)", source)
        self.assertIn("num !== null && num < 0 ? NEGATIVE_FONT_COLOR : NORMAL_FONT_COLOR", source)
        self.assertIn('.replace(/,/g, "")', source)
        # 初次載入：後端 negative 標記若與當下值 >=0 不符就不上紅字
        self.assertIn("if (cell?.negative && !isNonNegativeNumber(rawValue)) cellValue.fc = NEGATIVE_FONT_COLOR;", source)
        self.assertNotIn("if (cell?.negative) cellValue.fc = NEGATIVE_FONT_COLOR;", source)
        # 使用者改格子：hook 內立刻依新值設 fc（setCellFormat 不觸發 hook）
        self.assertIn("saveCell(r, c, oldValue, newValue);", source[source.index("cellUpdated: function"):])
        hook = source[source.index("function saveCell("):source.index("function pushUndo(")]
        self.assertIn("syncEditedCellFontColor(r, c, newValue);", hook)
        self.assertLess(hook.index("syncEditedCellFontColor(r, c, newValue);"), hook.index('apiPatch("/api/main-file/cell"'))
        self.assertIn('ls.setCellFormat(r, c, "fc", wanted);', source)
        # affected_cells：setCellValue 連字色一起設（黑字也明確設）
        self.assertIn("{ v: nextValue, fc: fontColorForValue(nextValue) },", hook)

    def test_frontend_clear_cell_goes_through_save_hook(self):
        source = (Path(__file__).resolve().parents[1] / "static" / "modules" / "main_preview_v2.js").read_text(encoding="utf-8")
        clear = source[source.index("function bindClearCell()"):source.index("function bindFrozenBoundaryKeyboardScroll()")]
        # Luckysheet 自己的清除不觸發 cellUpdated；要換掉它並用 setCellValue 才會存檔
        self.assertIn('"#luckysheet-delete-text").off("click").on("click"', clear)
        self.assertIn("clearCell(row[0], column[0]);", clear)
        self.assertIn('setCellValue(r, c, { v: "", m: "", ct:', source)
        created = source[source.index("workbookCreateAfter: function"):]
        self.assertIn("bindClearCell();", created[:600])

    def test_frontend_paste_and_undo_replace_luckysheet_screen_only_versions(self):
        source = (Path(__file__).resolve().parents[1] / "static" / "modules" / "main_preview_v2.js").read_text(encoding="utf-8")
        paste = source[source.index("rangePasteBefore: function"):source.index("workbookCreateAfter: function")]
        self.assertIn("pasteSingleCell(ranges, text);", paste)
        self.assertIn("return false;", paste)
        self.assertIn('"#luckysheet-icon-undo").off("click").on("click", undoLastEdit)', source)
        self.assertIn("{ undo: undoEntry.undo }", source)

    def _edit(self, **body):
        with patch("app.routers.main_file.db.get_setting", side_effect=self._fake_setting), \
             patch("app.routers.main_file.backup_main_file"):
            return self.client.patch("/api/main-file/cell", json=body)

    def _cell(self, row, col):
        wb = openpyxl.load_workbook(self.main_path)
        try:
            return wb.worksheets[0].cell(row=row, column=col).value
        finally:
            wb.close()

    def test_undo_restores_exact_original_values(self):
        originals = ["007", 1 / 3, 1.2345678901234567, 0.1 + 0.2, "=1+2", datetime(2026, 12, 30, 8, 5), None, 0, True, " 1-2 "]
        wb = openpyxl.load_workbook(self.main_path)
        for index, value in enumerate(originals):
            wb.worksheets[0].cell(row=20 + index, column=2).value = value
        wb.save(self.main_path)
        wb.close()
        for index, value in enumerate(originals):
            row = 20 + index
            value = self._cell(row, 2) if isinstance(value, float) else value  # openpyxl 存檔只留 16 位
            edited = self._edit(row=row, col=2, value="55")
            self.assertEqual(edited.status_code, 200, edited.text)
            self.assertNotEqual(self._cell(row, 2), value)
            undone = self._edit(row=row, col=2, undo=edited.json()["undo"])
            self.assertEqual(undone.status_code, 200, undone.text)
            restored = self._cell(row, 2)
            self.assertEqual((type(restored), restored), (type(value), value))

    def test_undo_works_after_writing_a_long_decimal(self):
        edited = self._edit(row=3, col=2, value="1.2345678901234567").json()
        self.assertEqual(self._edit(row=3, col=2, undo=edited["undo"]).status_code, 200)

    def test_undo_refused_when_cell_changed_again(self):
        edited = self._edit(row=3, col=2, value="A").json()
        self._edit(row=3, col=2, value="B")
        response = self._edit(row=3, col=2, undo=edited["undo"])
        self.assertEqual(response.status_code, 409)
        self.assertEqual(self._cell(3, 2), "B")

    def test_unreadable_balance_reports_reason_and_saves_nothing(self):
        before = self.main_path.read_bytes()
        with patch("app.routers.main_file.recalc_batch_balances_for_cell", side_effect=ValueError("結存無法讀取")):
            response = self._edit(row=3, col=2, value="1")
        self.assertEqual(response.status_code, 400)
        self.assertIn("結存無法讀取", response.json()["detail"])
        self.assertEqual(self.main_path.read_bytes(), before)

    def test_undo_rejects_broken_token(self):
        before = self.main_path.read_bytes()
        rest = '"row": 3, "sheet": "2026", "state": "", "stock": null}'
        for token in ("x", "{}", "[]", '{"cells": [[2, "bad", 1]], ' + rest, '{"cells": [[2, "date", 5]], ' + rest, '{"cells": [[0, "raw", 5]], ' + rest):
            self.assertEqual(self._edit(row=3, col=2, undo=token).status_code, 400, token)
        self.assertEqual(self.main_path.read_bytes(), before)

    def test_undo_restores_balance_and_supplement_record(self):
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.append(["料號", "", "", "", "", "", "", "盤點", "1-1", "PO", "MODEL"])
        ws["L1"], ws["M1"], ws["N1"] = "1-2", "PO", "MODEL"
        ws["O1"], ws["P1"], ws["Q1"] = "1-3", "PO", "MODEL"
        # 結餘跟重算差 1，且第二批整組空白：復原要回到這個樣子，不是重算後的樣子
        ws.append(["PART-1", "", "", "", "", "", "", 100, "=10+5", 30, 86, None, None, None, None, 6, 80])
        wb.save(self.main_path)
        wb.close()
        saved = []
        stock = [81.0]

        def row_values():
            return [self._cell(2, col) for col in range(1, 18)]
        original = row_values()
        with patch("app.routers.main_file.db.get_order_by_code", return_value={"id": 7}), \
             patch("app.routers.main_file.db.get_order_supplements", return_value={}), \
             patch("app.routers.main_file.db.get_snapshot", side_effect=lambda: {"PART-1": {"stock_qty": stock[-1]}}), \
             patch("app.routers.main_file.db.update_snapshot_stock", side_effect=lambda rows: stock.append(rows["PART-1"]) or 1), \
             patch("app.routers.main_file.db.get_active_merge_drafts", return_value=[]), \
             patch("app.routers.main_file.db.replace_order_supplements", side_effect=lambda ids, data: saved.append(data)):
            edited = self._edit(row=2, col=9, value="40")
            self.assertEqual(edited.status_code, 200, edited.text)
            self.assertEqual((self._cell(2, 11), self._cell(2, 17)), (110, 104))
            undone = self._edit(row=2, col=9, undo=edited.json()["undo"])
            self.assertEqual(undone.status_code, 200, undone.text)
            self.assertEqual(row_values(), original)
            self.assertEqual({c["col"]: c["value"] for c in undone.json()["affected_cells"]}, {11: 86, 17: 80})
            self.assertEqual(stock, [81.0, 104.0, 81.0])
            # 改完空白批次再復原，不能留下多出來的結餘
            edited = self._edit(row=2, col=12, value="3")
            self.assertEqual(self._cell(2, 14), 89)
            self.assertEqual(self._edit(row=2, col=12, undo=edited.json()["undo"]).status_code, 200)
            self.assertEqual(row_values(), original)
            # 改完後又有新批次寫進主檔：不能只退回一半
            edited = self._edit(row=2, col=9, value="40")
            wb = openpyxl.load_workbook(self.main_path)
            wb.active["R1"] = "1-4"
            wb.save(self.main_path)
            wb.close()
            self.assertEqual(self._edit(row=2, col=9, undo=edited.json()["undo"]).status_code, 409)
        saved = saved[:2]
        self.assertEqual(saved, [{7: {"PART-1": 40.0}}, {7: {"PART-1": 15.0}}])

    def test_frontend_tab_activation_uses_file_version(self):
        source = (Path(__file__).resolve().parents[1] / "static" / "modules" / "main_preview_v2.js").read_text(encoding="utf-8")
        activated = source[source.index("export async function onMainPreviewV2TabActivated"):source.index("export async function refreshMainPreviewV2")]
        self.assertIn("isSameMainFile(_lastFreshness, payload)", activated)
        self.assertNotIn("_lastLoadedAt", source)
        self.assertIn("payload.mtime_ns}:${payload.file_size", source)
        # 缺 mtime 欄才退回 loaded_at
        self.assertIn("if (current.fileVersion) return current.fileVersion === previous.fileVersion;", source)
        self.assertIn("return current.loadedAt === previous.loadedAt;", source)
        # 存檔成功後更新或清掉 freshness
        self.assertIn("updateFreshnessAfterSave(json);", source)
        self.assertIn("_lastFreshness = saved.fileVersion ? saved : null;", source)


if __name__ == "__main__":
    unittest.main()


class MainPreviewSpeedupTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYTEST_CURRENT_TEST", "1")
        cls.client = TestClient(app)

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.main_path = Path(self._tmp.name) / "main.xlsx"
        _build_main(self.main_path)
        self._patches = [
            patch("app.routers.main_file.db.get_setting", side_effect=self._fake_setting),
            patch("app.services.main_preview.MAIN_PREVIEW_CACHE_DIR", Path(self._tmp.name) / "cache"),
        ]
        for p in self._patches:
            p.start()

    def tearDown(self):
        for p in self._patches:
            p.stop()
        self._tmp.cleanup()

    def _fake_setting(self, key, default=""):
        return {
            "main_file_path": str(self.main_path),
            "main_filename": "main.xlsx",
            "main_loaded_at": "2026-11-13T12:00:00",
        }.get(key, default)

    def test_compact_has_same_values_without_styles(self):
        full = self.client.get("/api/main-file/preview").json()
        compact = self.client.get("/api/main-file/preview?compact=1").json()
        self.assertNotIn("compact", full)
        self.assertTrue(compact.pop("compact"))
        expected = {k: v for k, v in full.items() if k not in ("sheet", "style_preserved", "cache_version")}
        self.assertEqual({k: v for k, v in compact.items() if k != "sheet"}, expected)
        for full_row, compact_row in zip(full["sheet"]["rows"], compact["sheet"]["rows"]):
            self.assertEqual(
                compact_row["cells"],
                [
                    {k: v for k, v in c.items() if k in ("col", "value", "negative")}
                    for c in full_row["cells"] if c["value"] != ""
                ],
            )
        self.assertEqual(len(full["sheet"]["rows"]), len(compact["sheet"]["rows"]))
        for key in ("name", "row_count", "col_count"):
            self.assertEqual(full["sheet"][key], compact["sheet"][key])

    def test_compact_formats_values_like_full_preview(self):
        wb = openpyxl.load_workbook(self.main_path)
        ws = wb.worksheets[0]
        for col, (value, number_format) in enumerate([
            (1234567.5, "#,##0.00"), (0.125, "0.0%"), (datetime(2026, 12, 30, 8, 5), "yyyy/mm/dd"),
            (True, "General"), ("007", "@"), ("  ", "General"), (-0.5, "0.0"), (1 / 3, "General"),
        ], start=1):
            ws.cell(row=6, column=col, value=value).number_format = number_format
        wb.save(self.main_path)
        wb.close()
        full = self.client.get("/api/main-file/preview").json()["sheet"]["rows"][5]["cells"]
        compact = self.client.get("/api/main-file/preview?compact=1").json()["sheet"]["rows"][5]["cells"]
        self.assertEqual(len(compact), 8)
        self.assertEqual(
            [(c["col"], c["value"], c.get("negative")) for c in compact],
            [(c["col"], c["value"], c.get("negative")) for c in full if c["value"] != ""],
        )

    def test_compact_reads_cells_outside_a_stale_dimension(self):
        with zipfile.ZipFile(self.main_path) as archive:
            parts = {name: archive.read(name) for name in archive.namelist()}
        sheet_part = "xl/worksheets/sheet1.xml"
        parts[sheet_part], replaced = re.subn(rb'<dimension ref="[^"]+"', b'<dimension ref="A1:B1"', parts[sheet_part])
        self.assertEqual(replaced, 1)
        with zipfile.ZipFile(self.main_path, "w") as archive:
            for name, data in parts.items():
                archive.writestr(name, data)
        sheet = self.client.get("/api/main-file/preview?compact=1").json()["sheet"]
        cells = {(row["index"], c["col"]): c["value"] for row in sheet["rows"] for c in row["cells"]}
        self.assertEqual(cells[(2, 5)], "-5")

    def test_compact_supports_xls(self):
        converted = openpyxl.load_workbook(self.main_path, data_only=True)
        expected = self.client.get("/api/main-file/preview?compact=1").json()["sheet"]["rows"]
        self.main_path = self.main_path.with_suffix(".xls")
        self.main_path.write_bytes(b"xls")
        with patch("app.services.main_preview.open_workbook_any", return_value=converted):
            response = self.client.get("/api/main-file/preview?compact=1")
        self.assertEqual(response.status_code, 200)
        values = lambda rows: [[(c["col"], c["value"]) for c in row["cells"]] for row in rows]
        self.assertEqual(values(response.json()["sheet"]["rows"]), values(expected))

    def test_meta_returns_loaded_at_and_file_version(self):
        response = self.client.get("/api/main-file/preview?meta=1")
        self.assertEqual(response.status_code, 200)
        stat = self.main_path.stat()
        self.assertEqual(response.json(), {
            "filename": "main.xlsx",
            "loaded_at": "2026-11-13T12:00:00",
            "mtime_ns": stat.st_mtime_ns,
            "file_size": stat.st_size,
        })
        full = self.client.get("/api/main-file/preview").json()
        compact = self.client.get("/api/main-file/preview?compact=1").json()
        self.assertEqual(full["mtime_ns"], stat.st_mtime_ns)
        self.assertEqual(compact["mtime_ns"], stat.st_mtime_ns)

    def test_meta_file_version_changes_when_main_file_saved(self):
        before = self.client.get("/api/main-file/preview?meta=1").json()
        wb = openpyxl.load_workbook(self.main_path)
        wb.worksheets[0]["E2"] = 50
        save_main_workbook(wb, self.main_path)
        wb.close()
        os.utime(self.main_path, ns=(1, max(self.main_path.stat().st_mtime_ns, before["mtime_ns"]) + 10**9))
        after = self.client.get("/api/main-file/preview?meta=1").json()
        self.assertNotEqual(after["mtime_ns"], before["mtime_ns"])
        # loaded_at 語意不變：只有上傳／載入才會變
        self.assertEqual(after["loaded_at"], before["loaded_at"])

    def test_cached_bytes_reused_until_main_file_changes(self):
        first = self.client.get("/api/main-file/preview")
        with patch("app.services.main_preview.read_live_main_preview") as reader:
            again = self.client.get("/api/main-file/preview")
            reader.assert_not_called()
        self.assertEqual(again.content, first.content)

        wb = openpyxl.load_workbook(self.main_path)
        wb.worksheets[0]["A3"] = "EC-9"
        wb.save(self.main_path)
        wb.close()
        os.utime(self.main_path, ns=(1, self.main_path.stat().st_mtime_ns + 10**9))
        changed = self.client.get("/api/main-file/preview").json()
        a3 = next(c for c in changed["sheet"]["rows"][2]["cells"] if c["col"] == 1)
        self.assertEqual(a3["value"], "EC-9")

    def test_etag_304_still_works_for_compact(self):
        first = self.client.get("/api/main-file/preview?compact=1")
        etag = first.headers["etag"]
        self.assertNotEqual(etag, self.client.get("/api/main-file/preview").headers["etag"])
        second = self.client.get("/api/main-file/preview?compact=1", headers={"If-None-Match": etag})
        self.assertEqual(second.status_code, 304)
