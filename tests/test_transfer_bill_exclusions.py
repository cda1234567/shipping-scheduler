"""RM-20261230001～RM-20261230004 不計入待調撥、一鍵調撥、低庫存領用量。

用記憶體 SQLite 實際執行產品的 SQL（%s → ?），不連正航。
"""
from __future__ import annotations

import sqlite3
import unittest
from contextlib import contextmanager
from datetime import date
from unittest.mock import patch

from app.services import erp_transfer_exclusions as ex
from app.services import low_stock
from app.services import st_pending_transfer as spt

BILL_1, BILL_2 = "RM-20261230001", "RM-20261230002"


class _Cursor:
    def __init__(self, conn):
        self.cur = conn.cursor()

    def execute(self, sql, params=()):
        self.cur.execute(sql.replace(" WITH (NOLOCK)", "").replace("%s", "?"), tuple(params))

    def fetchall(self):
        return self.cur.fetchall()


class _Conn:
    def __init__(self, raw):
        self.raw = raw

    def cursor(self):
        return _Cursor(self.raw)


class TransferBillExclusionTests(unittest.TestCase):
    def setUp(self):
        self.raw = sqlite3.connect(":memory:")
        self.addCleanup(self.raw.close)
        self.raw.execute("CREATE TABLE comProdRec(Flag INT, BillNO TEXT, BillDate INT, ProdID TEXT, "
                         "WareOut TEXT, WareID TEXT, Quantity REAL)")
        self.conn = _Conn(self.raw)

    def add(self, bill, part, qty, out="001", into="015", day=20261230, flag=400):
        self.raw.execute("INSERT INTO comProdRec VALUES(?,?,?,?,?,?,?)", (flag, bill, day, part, out, into, qty))

    def test_list_is_exactly_four_bills(self):
        self.assertEqual(ex.EXCLUDED_TRANSFER_BILLS, (BILL_1, BILL_2, "RM-20261230003", "RM-20261230004"))

    def test_empty_list_adds_no_condition(self):
        self.add(BILL_1, "P", 5)
        with patch.object(ex, "EXCLUDED_TRANSFER_BILLS", ()):
            self.assertEqual(spt.query_transfers(self.conn, date(2026, 12, 1), "001", "015"), {"P": 5})
            self.assertEqual(low_stock._query_usage(self.conn, "001", date(2026, 12, 1), date(2026, 12, 31)), {"P": (5, 1)})
            self.assertEqual(spt.detect_settle_date(self.conn, ["P"], date(2026, 12, 1), "001", "015"), date(2026, 12, 30))

    def test_query_transfers_skips_both_directions_only_for_listed_bills(self):
        self.add(BILL_1, "P", 1000)
        self.add(BILL_1, "P", 300, out="015", into="001")
        self.add(BILL_2, "Q", 700, out="015", into="001")
        self.add("RM-20261230901", "P", 40)                          # 同一天的其他單照算
        self.add("RM-20261230902", "P", 10, out="015", into="001")   # 其他退回照算
        self.assertEqual(spt.query_transfers(self.conn, date(2026, 12, 1), "001", "015"), {"P": 30})

    def test_detect_settle_date_ignores_listed_bills(self):
        parts = ["P", "Q", "R"]
        self.add("RM-20261210001", "P", 1, day=20261210)
        for part in parts:
            self.add(BILL_1, part, 1)
            self.add(BILL_2, part, 1)
        start = date(2026, 12, 1)
        self.assertEqual(spt.detect_settle_date(self.conn, parts, start, "001", "015"), date(2026, 12, 10))
        # 同一天有其他調撥單時，那一天仍可成為結算日
        self.add("RM-20261230901", "P", 1)
        self.add("RM-20261230901", "Q", 1)
        self.assertEqual(spt.detect_settle_date(self.conn, parts, start, "001", "015"), date(2026, 12, 30))

    def test_low_stock_usage_skips_transfer_but_keeps_sales(self):
        self.add(BILL_1, "P", 1000)
        self.add(BILL_2, "P", 500)
        self.add(BILL_2, "ONLY-EXCLUDED", 9)
        self.add("RM-20261230901", "P", 40)
        self.add("ST-1", "P", 7, out="", into="001", flag=500)
        self.add("ST-2", "P", 3, out="", into="001", flag=501)
        self.add(BILL_1, "P", 2, out="", into="001", flag=500)  # 同號銷貨也不排除：條件只套在 Flag 400
        start, end = date(2026, 12, 1), date(2026, 12, 31)
        expected = {"P": (52, 4)}
        self.assertEqual(low_stock._query_usage(self.conn, "001", start, end), expected)
        self.assertEqual(low_stock._query_usage(self.conn, "001", start, end, ["P", "ONLY-EXCLUDED"]), expected)

    def _patched(self, *extra):
        """10-3 為截止批次（料 CUT，12/10 調撥），10-5 發了 P 100、T-TAB 50。"""
        batches = spt.list_batches([
            {"id": i, "code": code, "status": "dispatched", "created_at": at, "first_dispatched_at": at}
            for i, code, at in ((1, "10-3", "2026-12-01T08:00:00"), (2, "10-5", "2026-12-20T08:00:00"))])
        consumed = {1: [("CUT", 1.0)], 2: [("P", 100.0), ("T-TAB", 50.0)]}

        @contextmanager
        def session():
            yield self.conn

        return [
            patch.object(spt, "list_batches", return_value=batches),
            patch.object(spt, "_consumptions", side_effect=lambda ids, loaded: [x for i in ids for x in consumed[i]]),
            patch.object(spt, "ware_ids", return_value=("001", "015")),
            patch.object(spt.part_conversion, "active_map", return_value={}),
            patch.object(low_stock, "_erp_session", session),
            patch.object(spt.db, "get_setting", return_value=""),
            patch.object(spt.db, "successful_erp_transfers", return_value=[]),
            *extra,
        ]

    def _seed(self):
        self.add("RM-20261210001", "CUT", 1, day=20261210)
        self.add(BILL_1, "CUT", 1)  # 若沒排除，結算日會被拉到 12/30
        self.add(BILL_1, "P", 60)
        self.add(BILL_2, "T-TAB", 45, out="002")
        self.add("RM-20261230901", "P", 30)
        self.add("RM-20261230901", "T-TAB", 5, out="002")

    def _start(self, patches):
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def test_pending_compute_end_to_end(self):
        self._seed()
        cut = {"batch": None, "source": "setting_fallback", "move_no": "", "warnings": []}
        self._start(self._patched())
        cut["batch"] = spt.list_batches()[0]
        with patch.object(spt, "effective_cutoff", return_value=cut):
            result = spt.compute((), {})
        self.assertEqual(result["info"]["settle_date"], "2026-12-10")
        self.assertEqual(result["parts"]["P"], {"deducted": 100, "transferred": 30, "pending": 70, "over": 0})

    def test_one_click_batch_breakdown_end_to_end(self):
        """一鍵調撥預覽與寫入都用 batch_breakdown；001 與客供料 002 都不算這兩張單。"""
        self._seed()
        self._start(self._patched(
            patch.object(spt, "get_cutoff_setting", return_value="10-3"),
            patch.object(spt, "_main_batch_usage", return_value={"10-5": {"P": 100.0, "T-TAB": 50.0}})))
        out = spt.batch_breakdown("CHIComp03")
        self.assertEqual(out["warnings"], [])
        self.assertEqual(out["batches"][0]["rows"], [
            {"part": "P", "pending": 70, "ware_out": "001"},
            {"part": "T-TAB", "pending": 45, "ware_out": "002"},
        ])


if __name__ == "__main__":
    unittest.main()
