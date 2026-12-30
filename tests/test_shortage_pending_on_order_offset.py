"""v2026.12.16.1：缺料採購待調撥在途抵扣（12/16 Andy）測試。

全程使用假資料與記憶體 SQLite，不連任何正式正航資料庫。
"""
from __future__ import annotations

import sqlite3
import subprocess
import unittest
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import app.database as db
from app.routers import dispatch as dispatch_router
from app.services import erp_purchase as ep
from app.services import erp_stock
from app.services import low_stock
from app.services import moq as moq_service
from app.services import part_conversion
from app.services import shortage_purchase as sp
from app.services import st_pending_transfer as spt

NOW = datetime(2026, 12, 16, 17, 35)


class _FakeErpCursor:
    """模擬正航唯讀查詢：同時支援 comProdRec (Flag=400) 與 ordBillSub (Flag=4)。"""

    def __init__(self, state):
        self.state = state
        self.rows = []

    def execute(self, sql, params=None):
        s = " ".join(sql.split())
        self.state["sql"].append((s, params))
        assert "INSERT" not in s.upper() and "UPDATE" not in s.upper() and "DELETE" not in s.upper(), s
        if "comProdRec" in s and "Flag = 400" in s:
            if s.startswith("SELECT BillDate, ProdID"):
                st, gl, start, *parts = params
                self.rows = sorted({
                    (d, p)
                    for d, p, wo, wi, q in self.state["transfers"]
                    if wo == st and wi == gl and d >= start and p in parts
                })
            else:
                after, st, gl, gl2, st2, *_excluded = params
                agg = {}
                for d, p, wo, wi, q in self.state["transfers"]:
                    if d > after and ((wo == st and wi == gl) or (wo == gl2 and wi == st2)):
                        agg[(p, wo)] = agg.get((p, wo), 0.0) + q
                self.rows = [(p, wo, q) for (p, wo), q in agg.items()]
        elif "ordBillSub" in s and "QtyRemain" in s:
            if self.state.get("po_offline"):
                raise erp_stock.ErpUnavailable("ERP offline (test)")
            assert "s.PreInDate >= %s" in s, s
            cutoff, *part_params = params
            wanted = {str(p).strip().upper() for p in part_params}
            self.rows = [
                (bill_no, row_no, prod_id, qty_remain, pre_in_date)
                for bill_no, row_no, prod_id, qty_remain, bill_status, endacase, pre_in_date in self.state["open_pos"]
                if bill_status == 0 and endacase == 0 and qty_remain > 0
                and pre_in_date is not None and int(pre_in_date) >= int(cutoff)
                and str(prod_id).strip().upper() in wanted
            ]
        else:
            self.rows = []

    def fetchall(self):
        return list(self.rows)

    def fetchone(self):
        return self.rows[0] if self.rows else None


class _FakeErpConn:
    def __init__(self, state):
        self.state = state

    def cursor(self):
        return _FakeErpCursor(self.state)


class PendingOnOrderOffsetBase(unittest.TestCase):
    """預設環境：截止批次 12-5（於 12/06 調撥完成）；後續批次 12-10（#10）、12-22（#22）。"""

    TARGET_DB = "CHIComp03"

    def setUp(self):
        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(db._CREATE_SQL)
        self.loaded_at = "2026-12-16T12:00:00"
        self.conversions = {}
        self.st = {}
        self.site_moq = {}
        self.on_order = {}
        self.groups = []
        self.erp_state = {
            "sql": [],
            "transfers": [
                # 12-5 在 12/06 調撥完成（讓 settle_date 自動偵測為 2026-12-06）
                (20261206, "CUTOFF-PART", "001", "015", 100.0),
            ],
            # (bill_no, row_no, prod_id, qty_remain, bill_status, endacase_date, pre_in_date)
            "open_pos": [],
            "po_offline": False,
        }
        self.sessions = {}

        @contextmanager
        def temp_conn():
            yield self.conn
            self.conn.commit()

        @contextmanager
        def erp_session():
            yield _FakeErpConn(self.erp_state)

        @contextmanager
        def source_down():
            raise erp_stock.ErpUnavailable("source offline (test)")
            yield  # pragma: no cover

        moq_service.clear_receipt_cache()
        self.addCleanup(moq_service.clear_receipt_cache)

        patches = [
            patch.object(db, "get_conn", temp_conn),
            patch.object(db, "get_st_inventory_stock", lambda: self.st),
            patch.object(dispatch_router, "build_dispatch_groups",
                         lambda ids, dec: [g for g in self.groups if g["order_id"] in ids]),
            patch.object(low_stock, "_erp_session", erp_session),
            patch.object(low_stock, "_query_on_order", lambda conn, parts, today, md: self.on_order),
            patch.object(low_stock, "get_config", lambda: {"on_order_max_overdue_days": 90}),
            patch.object(ep, "_source_session", source_down),
            patch.object(ep, "get_config", lambda: {"label": "公司3（正式）", "available": True, "is_test": False}),
            patch.object(erp_stock, "get_settings", lambda: {"database": self.TARGET_DB, "ware_id": "001"}),
            patch.object(spt, "ware_ids", lambda: ("001", "015")),
            patch.object(part_conversion, "active_map", lambda: self.conversions),
            patch.object(moq_service, "_query_last_receipts", lambda parts: {}),
            patch.object(moq_service, "site_moq_map", lambda: self.site_moq),
            patch.object(moq_service, "_erp_min_purch", lambda parts: {}),
            patch.object(sp, "local_now", lambda: NOW),
            patch.object(sp, "_already_ordered", lambda parts: [
                (p.setdefault("already_ordered", []), p.setdefault("already_ordered_deleted", []))
                for p in parts
            ]),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

        db.set_setting("st_inventory_loaded_at", self.loaded_at)
        self.add_order(5, "12-5", "2026-12-05T10:00:00")
        self.consume(5, "CUTOFF-PART", 100.0, at="2026-12-05T10:00:00")
        self.conn.execute(
            "INSERT INTO erp_transfers(batch_key, batch_code, target_db, move_no, status, move_date)"
            " VALUES('2026/12-5', '12-5', ?, 'RM-20261206001', 'ok', 20261206)",
            (self.TARGET_DB,),
        )
        self.add_order(10, "12-10", "2026-12-10T10:00:00")
        self.add_order(22, "12-22", "2026-12-16T09:00:00")
        self.conn.commit()

    def add_order(self, oid: int, code: str, dispatched_at: str, status: str = "dispatched"):
        self.conn.execute(
            "INSERT INTO orders(id, code, model, po_number, status, ship_date, delivery_date) VALUES(?,?,?,?,?,?,?)",
            (oid, code, f"M-{code}", f"PO-{oid}", status, "2027-01-15", "2027-01-15"),
        )
        if status in ("dispatched", "completed"):
            cur = self.conn.execute(
                "INSERT INTO dispatch_sessions(order_id, dispatched_at) VALUES(?,?)",
                (oid, dispatched_at),
            )
            self.sessions[oid] = cur.lastrowid

    def consume(self, oid: int, part: str, qty: float, at: str = "2026-12-10T10:00:00"):
        self.conn.execute(
            "INSERT INTO st_dispatch_consumptions(dispatch_session_id, order_id, part_number, used_qty, consumed_at, rolled_back_at)"
            " VALUES(?,?,?,?,?,'')",
            (self.sessions[oid], oid, part, qty, at),
        )

    def add_open_po(self, bill_no: str, row_no: int, prod_id: str, qty_remain: float,
                    *, bill_status: int = 0, endacase: int = 0, pre_in_date: int | None = 20261226):
        self.erp_state["open_pos"].append(
            (bill_no, row_no, prod_id, float(qty_remain), bill_status, endacase, pre_in_date)
        )

    def add_po_alloc(self, bill_no: str, row_no: int, part: str, order_id: int, qty: float,
                     kind: str = "order", target_db: str | None = None):
        db.save_po_line_allocations(
            1,
            bill_no,
            target_db or self.TARGET_DB,
            [{"row_no": row_no, "part_number": part, "order_id": order_id, "qty": qty, "kind": kind, "source": "shortage_po"}],
        )

    def set_group_1222(self, items: list[tuple[str, float]]):
        self.groups = [{
            "order_id": 22,
            "batch_code": "12-22",
            "po_number": "PO-22",
            "model": "M-12-22",
            "ship_date": "2027-01-15",
            "items": [{"part": p, "desc": "0402", "need_qty": q} for p, q in items],
        }]

    def run_list(self, order_ids=None):
        res = sp.build_shortage_list(order_ids or [22])
        return res, {p["part_number"]: p for p in res["parts"]}


class Andy1216ScenarioTests(PendingOnOrderOffsetBase):
    """Andy 12/16 決議的實例與核心邊界情境。"""

    def test_ec_10037a_assigned_po_offsets_12_10_and_extra_po_does_not_affect(self):
        self.consume(10, "EC-10037A", 10000)
        self.st = {"EC-10037A": 0}
        self.site_moq = {"EC-10037A": 10000}
        self.set_group_1222([("EC-10037A", 10000)])
        self.add_open_po("PO-20261119002", 1, "EC-10037A", 10000)
        self.add_po_alloc("PO-20261119002", 1, "EC-10037A", 10, 10000, kind="order")
        self.add_open_po("PO-20261216011", 1, "EC-10037A", 20000)
        self.add_po_alloc("PO-20261216011", 1, "EC-10037A", 22, 10000, kind="order")
        self.add_po_alloc("PO-20261216011", 1, "EC-10037A", 0, 10000, kind="pending_transfer")

        _, parts = self.run_list([22])
        row = parts["EC-10037A"]
        self.assertEqual(row["pending_transfer"], 10000)
        self.assertEqual(row["pending_offset_on_order"], 10000)
        self.assertEqual(row["pending_transfer_effective"], 0)
        self.assertEqual(row["pending_offsets"], [{
            "batch": "12-10", "order_id": 10, "bill_no": "PO-20261119002",
            "row_no": 1, "qty": 10000.0, "kind": "assigned",
        }])
        self.assertEqual((row["shortage"], row["need_qty"], row["suggested_qty"]), (10000, 10000, 10000))
        self.assertEqual([(a["order_id"], a["qty"], a["kind"]) for a in row["allocations"]],
                         [(22, 10000.0, "order")])
        self.assertFalse([a for a in row["allocations"] if a["kind"] == "pending_transfer"])

        # 開單流程 prepare_groups 與 shortage_snapshot 一致
        line = sp.prepare_groups([{"supplier_id": "S1", "lines": [
            {"part_number": "EC-10037A", "qty": 10000, "price": 1, "pre_in_date": "2026-12-26"}
        ]}], [22])[0]["lines"][0]
        self.assertEqual([(a["order_id"], a["qty"], a["kind"]) for a in line["allocations"]],
                         [(22, 10000.0, "order")])
        snap = line["shortage_snapshot"]
        self.assertEqual(
            (snap["pending_transfer"], snap["pending_offset_on_order"], snap["pending_transfer_effective"],
             snap["shortage"], snap["suggested_qty"]),
            (10000, 10000, 0, 10000, 10000),
        )

    def test_ec_30009a_st_freed_when_12_10_covered_and_checked_order_po_reserved(self):
        self.consume(10, "EC-30009A", 4000)
        self.st = {"EC-30009A": 4000}
        self.site_moq = {"EC-30009A": 4000}
        self.set_group_1222([("EC-30009A", 12000)])
        self.add_open_po("PO-20261119002", 1, "EC-30009A", 4000)
        self.add_po_alloc("PO-20261119002", 1, "EC-30009A", 10, 4000, kind="order")
        self.add_open_po("PO-20261216011", 1, "EC-30009A", 12000)
        self.add_po_alloc("PO-20261216011", 1, "EC-30009A", 22, 12000, kind="order")

        _, parts = self.run_list([22])
        row = parts["EC-30009A"]
        self.assertEqual(row["pending_transfer"], 4000)
        self.assertEqual(row["pending_offset_on_order"], 4000)
        self.assertEqual(row["pending_transfer_effective"], 0)
        self.assertEqual((row["shortage"], row["need_qty"], row["suggested_qty"]), (8000, 8000, 8000))
        self.assertEqual([(a["order_id"], a["qty"], a["kind"]) for a in row["allocations"]],
                         [(22, 8000.0, "order")])

    def test_uc_50035b_unallocated_erp_po_offsets_pending_only_not_need(self):
        self.consume(10, "UC-50035B", 1000)
        self.st = {"UC-50035B": 0}
        self.site_moq = {"UC-50035B": 1000}
        self.set_group_1222([("UC-50035B", 1000)])
        self.add_open_po("PO-20261021010", 1, "UC-50035B", 8000)

        _, parts = self.run_list([22])
        row = parts["UC-50035B"]
        self.assertEqual(row["pending_transfer"], 1000)
        self.assertEqual(row["pending_offset_on_order"], 1000)
        self.assertEqual(row["pending_transfer_effective"], 0)
        self.assertEqual(row["pending_offsets"], [{
            "batch": "12-10", "order_id": 0, "bill_no": "PO-20261021010",
            "row_no": 1, "qty": 1000.0, "kind": "unassigned",
        }])
        # 需求本身不扣在途（R-E11），仍缺 1000
        self.assertEqual((row["shortage"], row["need_qty"], row["suggested_qty"]), (1000, 1000, 1000))
        self.assertEqual([(a["order_id"], a["qty"], a["kind"]) for a in row["allocations"]],
                         [(22, 1000.0, "order")])

    def test_ec_20141a_assigned_and_secondary_po_with_pending_transfer_alloc(self):
        self.consume(10, "EC-20141A", 4000)
        self.st = {"EC-20141A": 0}
        self.site_moq = {"EC-20141A": 4000}
        self.set_group_1222([("EC-20141A", 4000)])
        self.add_open_po("PO-20261119002", 1, "EC-20141A", 4000)
        self.add_po_alloc("PO-20261119002", 1, "EC-20141A", 10, 4000, kind="order")
        self.add_open_po("PO-20261216011", 1, "EC-20141A", 8000)
        self.add_po_alloc("PO-20261216011", 1, "EC-20141A", 22, 4000, kind="order")
        self.add_po_alloc("PO-20261216011", 1, "EC-20141A", 0, 4000, kind="pending_transfer")

        _, parts = self.run_list([22])
        row = parts["EC-20141A"]
        self.assertEqual(row["pending_transfer"], 4000)
        self.assertEqual(row["pending_offset_on_order"], 4000)
        self.assertEqual(row["pending_transfer_effective"], 0)
        self.assertEqual((row["shortage"], row["need_qty"], row["suggested_qty"]), (4000, 4000, 4000))
        self.assertEqual([(a["order_id"], a["qty"], a["kind"]) for a in row["allocations"]],
                         [(22, 4000.0, "order")])

    def test_single_unassigned_on_order_cannot_offset_two_batches_twice(self):
        self.add_order(11, "12-11", "2026-12-11T10:00:00")
        self.consume(10, "EC-SHARED", 5000, at="2026-12-10T10:00:00")
        self.consume(11, "EC-SHARED", 5000, at="2026-12-11T10:00:00")
        self.st = {"EC-SHARED": 0}
        self.site_moq = {"EC-SHARED": 1000}
        self.set_group_1222([("EC-SHARED", 2000)])
        self.add_open_po("PO-20261212001", 1, "EC-SHARED", 6000)

        _, parts = self.run_list([22])
        row = parts["EC-SHARED"]
        self.assertEqual(row["pending_transfer"], 10000)
        self.assertEqual(row["pending_offset_on_order"], 6000)
        self.assertEqual(row["pending_transfer_effective"], 4000)
        self.assertEqual(row["pending_offsets"], [
            {"batch": "12-10", "order_id": 0, "bill_no": "PO-20261212001", "row_no": 1, "qty": 5000.0, "kind": "unassigned"},
            {"batch": "12-11", "order_id": 0, "bill_no": "PO-20261212001", "row_no": 1, "qty": 1000.0, "kind": "unassigned"},
        ])
        # 缺 = 需求 2000 + 有效待調撥 4000 - ST 0 = 6000
        self.assertEqual((row["shortage"], row["suggested_qty"]), (6000, 6000))
        # allocations 的 pending_transfer 用有效量 4000（不是原始 10000）
        self.assertEqual([(a["order_id"], a["qty"], a["kind"]) for a in row["allocations"]],
                         [(22, 2000.0, "order"), (0, 4000.0, "pending_transfer")])

        # prepare_groups 同步使用有效待調撥
        line = sp.prepare_groups([{"supplier_id": "S1", "lines": [
            {"part_number": "EC-SHARED", "qty": 6000, "price": 1, "pre_in_date": "2026-12-26"}
        ]}], [22])[0]["lines"][0]
        self.assertEqual([(a["order_id"], a["qty"], a["kind"]) for a in line["allocations"]],
                         [(22, 2000.0, "order"), (0, 4000.0, "pending_transfer")])
        self.assertEqual(line["shortage_snapshot"]["pending_transfer"], 10000)
        self.assertEqual(line["shortage_snapshot"]["pending_offset_on_order"], 6000)
        self.assertEqual(line["shortage_snapshot"]["pending_transfer_effective"], 4000)

    def test_erp_offline_falls_back_to_old_algorithm_with_warning(self):
        self.consume(10, "EC-10037A", 10000)
        self.st = {"EC-10037A": 0}
        self.site_moq = {"EC-10037A": 10000}
        self.set_group_1222([("EC-10037A", 10000)])
        self.add_open_po("PO-20261119002", 1, "EC-10037A", 10000)
        self.add_po_alloc("PO-20261119002", 1, "EC-10037A", 10, 10000, kind="order")
        self.erp_state["po_offline"] = True

        res, parts = self.run_list([22])
        row = parts["EC-10037A"]
        self.assertEqual(row["pending_transfer"], 10000)
        self.assertEqual(row["pending_offset_on_order"], 0)
        self.assertEqual(row["pending_transfer_effective"], 10000)
        self.assertEqual(row["pending_offsets"], [])
        # 舊算法：10000 + 10000 - 0 = 20000
        self.assertEqual((row["shortage"], row["suggested_qty"]), (20000, 20000))
        self.assertEqual([(a["order_id"], a["qty"], a["kind"]) for a in row["allocations"]],
                         [(22, 10000.0, "order"), (0, 10000.0, "pending_transfer")])
        self.assertTrue(any("待調撥在途抵扣" in w and "退回舊算法" in w for w in res["warnings"]), res["warnings"])

    def test_non_pending_order_allocation_is_reserved_and_cannot_offset_pending(self):
        # 分配給本次勾選的 12-22 (#22) 與未發料訂單 (#99) 的量，都不能拿來抵 12-10 待調撥
        self.add_order(99, "12-30", "", status="merged")
        self.consume(10, "EC-RESERVE", 5000)
        self.st = {"EC-RESERVE": 0}
        self.site_moq = {"EC-RESERVE": 1000}
        self.set_group_1222([("EC-RESERVE", 3000)])
        self.add_open_po("PO-20261215001", 1, "EC-RESERVE", 10000)
        self.add_po_alloc("PO-20261215001", 1, "EC-RESERVE", 22, 4000, kind="order")
        self.add_po_alloc("PO-20261215001", 1, "EC-RESERVE", 99, 6000, kind="order")

        _, parts = self.run_list([22])
        row = parts["EC-RESERVE"]
        self.assertEqual(row["pending_transfer"], 5000)
        self.assertEqual(row["pending_offset_on_order"], 0)
        self.assertEqual(row["pending_transfer_effective"], 5000)
        self.assertEqual(row["shortage"], 8000)

    def test_other_target_db_allocations_ignored_and_part_conversion_resolved(self):
        # 料號轉換 OLD-PART -> NEW-PART；不同 target_db 的分配不影響（視同無網站分配 → 未指定）
        self.conversions = {"OLD-PART": "NEW-PART"}
        self.consume(10, "OLD-PART", 2000)
        self.st = {"NEW-PART": 0}
        self.site_moq = {"NEW-PART": 1000}
        self.set_group_1222([("NEW-PART", 3000)])
        self.add_open_po("PO-20261214001", 1, "OLD-PART", 2000)
        # CHIComp02 測試公司的分配（給勾選訂單 22）不應套用到 CHIComp03 的 PO
        self.add_po_alloc("PO-20261214001", 1, "OLD-PART", 22, 2000, kind="order", target_db="CHIComp02")

        _, parts = self.run_list([22])
        row = parts["NEW-PART"]
        self.assertEqual((row["pending_transfer"], row["pending_offset_on_order"], row["pending_transfer_effective"]),
                         (2000, 2000, 0))
        self.assertEqual(row["shortage"], 3000)
        self.assertEqual(row["pending_offsets"][0]["kind"], "unassigned")

    def test_overdue_pre_in_date_excluded_and_within_cutoff_offsets(self):
        # 2026-12-16 減 90 天 = 2026-09-17（20260917）；早於此日或 0 / 空的舊髒資料（不論指定或未指定）都不得抵扣也不出現在 pending_offsets
        self.assertEqual(low_stock.on_order_cutoff_yyyymmdd(NOW.date()), 20260917)

        # EC-10032A：只有 2006 年未結行（含未指定 + 指定給 12-10）、PreInDate=0、PreInDate=None、cutoff 前一日 → 全部排除、抵 0
        self.consume(10, "EC-10032A", 10000)
        self.st["EC-10032A"] = 0
        self.site_moq["EC-10032A"] = 10000
        self.add_open_po("20060503003", 13, "EC-10032A", 10000, pre_in_date=20060503)
        self.add_open_po("PO-20060503099", 1, "EC-10032A", 10000, pre_in_date=20060503)
        self.add_po_alloc("PO-20060503099", 1, "EC-10032A", 10, 10000, kind="order")
        self.add_open_po("PO-ZERO-DATE", 1, "EC-10032A", 5000, pre_in_date=0)
        self.add_open_po("PO-NULL-DATE", 1, "EC-10032A", 5000, pre_in_date=None)
        self.add_open_po("PO-BEFORE-CUTOFF", 1, "EC-10032A", 5000, pre_in_date=20260916)

        # EC-20023A：同時有 2006 舊髒資料與 cutoff 內的在途行 → 只用 cutoff 內的抵，2006 行不出現在 pending_offsets
        self.consume(10, "EC-20023A", 10000)
        self.st["EC-20023A"] = 0
        self.site_moq["EC-20023A"] = 1000
        self.add_open_po("20060503003", 2, "EC-20023A", 10000, pre_in_date=20060503)
        self.add_open_po("PO-20260917001", 1, "EC-20023A", 3000, pre_in_date=20260917)  # 剛好在 cutoff 當日
        self.add_open_po("PO-20261215002", 1, "EC-20023A", 4000, pre_in_date=20261220)  # 在 cutoff 內
        self.add_po_alloc("PO-20261215002", 1, "EC-20023A", 10, 4000, kind="order")

        self.set_group_1222([("EC-10032A", 10000), ("EC-20023A", 2000)])

        _, parts = self.run_list([22])

        # SQL 確認帶有 cutoff 參數 20260917
        po_sqls = [(sql, p) for sql, p in self.erp_state["sql"] if "ordBillSub" in sql and "QtyRemain" in sql]
        self.assertTrue(po_sqls)
        self.assertEqual(po_sqls[-1][1][0], 20260917)

        r1 = parts["EC-10032A"]
        self.assertEqual((r1["pending_transfer"], r1["pending_offset_on_order"], r1["pending_transfer_effective"]),
                         (10000, 0, 10000))
        self.assertEqual(r1["pending_offsets"], [])
        self.assertEqual((r1["shortage"], r1["suggested_qty"]), (20000, 20000))

        r2 = parts["EC-20023A"]
        self.assertEqual((r2["pending_transfer"], r2["pending_offset_on_order"], r2["pending_transfer_effective"]),
                         (10000, 7000, 3000))
        self.assertEqual(r2["pending_offsets"], [
            {"batch": "12-10", "order_id": 10, "bill_no": "PO-20261215002", "row_no": 1, "qty": 4000.0, "kind": "assigned"},
            {"batch": "12-10", "order_id": 0, "bill_no": "PO-20260917001", "row_no": 1, "qty": 3000.0, "kind": "unassigned"},
        ])
        self.assertFalse(any(o["bill_no"] == "20060503003" for o in r2["pending_offsets"]))
        # 缺 = 需求 2000 + 有效待調撥 3000 - ST 0 = 5000
        self.assertEqual((r2["shortage"], r2["suggested_qty"]), (5000, 5000))

        # prepare_groups / shortage_snapshot 同步排除 2006 舊髒資料
        lines = sp.prepare_groups([{"supplier_id": "S1", "lines": [
            {"part_number": "EC-10032A", "qty": 20000, "price": 1, "pre_in_date": "2026-12-26"},
            {"part_number": "EC-20023A", "qty": 5000, "price": 1, "pre_in_date": "2026-12-26"},
        ]}], [22])[0]["lines"]
        self.assertEqual(lines[0]["shortage_snapshot"]["pending_offset_on_order"], 0)
        self.assertEqual(lines[0]["shortage_snapshot"]["pending_transfer_effective"], 10000)
        self.assertEqual(lines[1]["shortage_snapshot"]["pending_offset_on_order"], 7000)
        self.assertEqual(lines[1]["shortage_snapshot"]["pending_transfer_effective"], 3000)

    def test_frontend_pending_tip_and_snapshot_use_effective_and_1216_tooltip(self):
        script = r"""
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
const source = fs.readFileSync('./static/modules/shortage_po.js', 'utf8')
  .replace(/^import [\s\S]*?;\r?\n/gm, '').replace(/^export /gm, '');
const ctx = vm.createContext({ console, document: { getElementById: () => null, querySelectorAll: () => [] }, window: {} });
vm.runInContext(source, ctx);
const run = code => vm.runInContext(code, ctx);
const tip = run(`pendingTip({
  pendingDeducted: 10000, pendingTransferred: 0, overTransfer: 0,
  pending: 10000, pendingEffective: 4000, pendingOffsetOnOrder: 6000,
  pendingOffsets: [{ batch: '12-10', bill_no: 'PO-1', row_no: 1, qty: 6000, kind: 'assigned' }]
})`);
assert.ok(tip.includes('有效待調撥 4,000'), tip);
assert.ok(tip.includes('已扣替前批買、還在途的量（12/16 Andy）'), tip);
const snap = run(`snapshotText({
  need: 10000, pending_transfer: 10000, pending_offset_on_order: 10000, pending_transfer_effective: 0,
  st: 0, shortage: 10000, moq: 10000, suggested_qty: 10000, qty: 10000, moq_round_qty: 0, user_over_qty: 0
})`);
assert.ok(snap.includes('待調撥 0（原 10,000，已扣在途 10,000）'), snap);
assert.ok(source.includes('已扣替前批買、還在途的量（12/16 Andy）'));
"""
        root = Path(__file__).resolve().parents[1]
        done = subprocess.run(
            ["node", "--input-type=module", "-e", script],
            cwd=root, capture_output=True, text=True, encoding="utf-8",
        )
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)


if __name__ == "__main__":
    unittest.main()
