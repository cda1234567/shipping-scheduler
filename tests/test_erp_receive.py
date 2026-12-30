from __future__ import annotations

import copy
import os
import re
import sqlite3
import unittest
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

import app.database as db
from app.services import erp_purchase as ep
from app.services import erp_receive as er
from app.services import erp_receive_schema as schema
from app.services import erp_stock

NOW = datetime(2026, 10, 30, 10, 0)
ENV = {"ERP_SQL_TEST_USER": "tester", "ERP_SQL_TEST_PASSWORD": "secret-pw", "ERP_WRITE_TARGET": "CHIComp13"}
FORBIDDEN = ("comInvoice", "stkBatchInvo", "accVoucher")


# ── 純函式 ───────────────────────────────────────────────────────────────────

class BillTaxTests(unittest.TestCase):
    """v2026.10.30.14：正航整單稅額（CHIComp03 實單）。"""

    @staticmethod
    def lines(amounts, rate="0.05"):
        out = []
        for a in amounts:
            amount, tax = er.calc_line_amounts(1, a, rate)
            out.append({"amount": amount, "tax": tax, "tax_rate": Decimal(rate)})
        return out

    def check(self, amounts, head, stored):
        ls = self.lines(amounts)
        self.assertEqual(er.allocate_bill_tax(ls), Decimal(head))
        self.assertEqual(sum(l["tax"] for l in ls), Decimal(head))
        self.assertEqual([int(l["tax"]) for l in ls], stored)

    def test_po_20261022003_28_lines(self):
        amounts = [1400, 700, 900, 700, 450, 400, 700, 730, 400, 400, 400, 400, 550, 770, 3600, 6000, 19000,
                   7500, 24500, 7000, 4800, 900, 900, 850, 7800, 8400, 5400, 1680]
        stored = [69, 34, 45, 35, 23, 20, 35, 37, 20, 20, 20, 20, 28, 39, 180, 300, 950, 375, 1225, 350, 240,
                  45, 45, 43, 390, 420, 270, 84]
        self.assertEqual(sum(amounts), 107230)
        self.check(amounts, 5362, stored)

    def test_real_rms_first_row_absorbs(self):
        self.check([26460, 12900, 22100, 68250, 232780, 232780, 130530], 36290,
                   [1322, 645, 1105, 3413, 11639, 11639, 6527])            # RM-20261012003
        self.check([67320, 71030, 8800, 143685, 24780, 207750, 17690], 27053,
                   [3365, 3552, 440, 7184, 1239, 10388, 885])              # RM-20261001005
        self.check([60170, 128235, 166500], 17745, [3008, 6412, 8325])     # RM-20260921005
        self.check([17935, 17935, 9963, 240960, 65276], 17603, [896, 897, 498, 12048, 3264])  # RM-20260917001
        self.check([80970, 197800, 85530], 18215, [4048, 9890, 4277])      # RM-20260914001
        self.check([20576, 44175, 1674], 3321, [1028, 2209, 84])           # RM-20260910001

    def test_real_rm_header_only(self):
        # RM-20261016002 / RM-20261006001 / RM-20261005001：表頭與整單四捨五入一致
        for amounts, head in (([405833, 19470], 21265), ([47076, 206710], 12689),
                              ([310600, 68160, 81310, 16262, 2574, 20570, 3699, 26730, 3739, 9500], 27157)):
            ls = self.lines(amounts)
            self.assertEqual(er.allocate_bill_tax(ls), Decimal(head))
            self.assertEqual(sum(l["tax"] for l in ls), Decimal(head))

    def test_same_as_per_line_when_no_diff(self):
        ls = self.lines([2000, 400])
        self.assertEqual(er.allocate_bill_tax(ls), Decimal(120))
        self.assertEqual([int(l["tax"]) for l in ls], [100, 20])

    def test_upward_and_zero_rate(self):
        ls = self.lines([10, 10, 10])          # 0.5 ×3 → 逐行 3，整單 round(1.5)=2
        self.assertEqual(er.allocate_bill_tax(ls), Decimal(2))
        self.assertEqual([int(l["tax"]) for l in ls], [0, 1, 1])
        ls = self.lines([4, 4, 4])             # 0.2 ×3 → 逐行 0，整單 round(0.6)=1
        self.assertEqual(er.allocate_bill_tax(ls), Decimal(1))
        self.assertEqual([int(l["tax"]) for l in ls], [1, 0, 0])
        ls = self.lines([1000], "0") + self.lines([10, 10, 10])
        self.assertEqual(er.allocate_bill_tax(ls), Decimal(2))


class TermsTests(unittest.TestCase):
    def check(self, d, doc, g, gd, c, cd, acc, prepay, encash=None):
        t = er.calc_terms(d, doc, g, gd, c, cd)
        self.assertEqual(t["AccMonth"], acc)
        self.assertEqual(t["PrepayDay"], prepay)
        if encash is not None:
            self.assertEqual(t["EncashDay"], encash)

    def test_vectors(self):
        self.check(20261027, 25, 1, 60, 0, 0, 202611, 20270129, 20261027)
        self.check(20261001, 25, 1, 30, 0, 0, 202610, 20261130)
        self.check(20261029, 31, 1, 30, 1, 30, 202610, 20261130, 20261130)
        self.check(20261021, 25, 1, 60, 1, 60, 202610, 20261230, 20261230)
        self.check(20261102, 25, 1, 60, 3, 0, 202611, 20270129, 20261102)
        self.check(20261016, 25, 2, 30, 2, 30, 202610, 20261124, 20261224)
        self.check(20260921, 25, 2, 30, 2, 30, 202609, 20261025, 20261124)
        self.check(20250725, 25, 2, 90, 0, 0, 202507, 20251023)
        self.check(20261030, 31, 2, 6, 2, 3, 202610, 20261106, 20261109)  # Andy 的鏈

    def test_doc_zero_is_month_end_and_december_rollover(self):
        self.check(20261215, 0, 2, 0, 0, 0, 202612, 20261231)
        self.check(20261226, 25, 1, 0, 0, 0, 202701, 20270131)

    def test_unknown_styles_fall_back_to_date(self):
        t = er.calc_terms(20261030, 31, 9, 5, 9, 5)
        self.assertEqual((t["PrepayDay"], t["EncashDay"]), (20261030, 20261030))


class AmountTests(unittest.TestCase):
    def test_rounding_half_up_to_integer(self):
        self.assertEqual(er.calc_line_amounts(100, 24, "0.05"), (Decimal(2400), Decimal(120)))
        self.assertEqual(er.calc_line_amounts(3, "0.5", "0.05"), (Decimal(2), Decimal(0)))  # 1.5 → 2, 0.1 → 0
        self.assertEqual(er.calc_line_amounts(9000, "0.46", "0.05"), (Decimal(4140), Decimal(207)))
        self.assertEqual(er.calc_line_amounts(10, "1.05", "0.05"), (Decimal(11), Decimal(1)))  # 10.5 → 11, 0.55 → 1

    def test_amount_ignores_discount(self):
        # 公司3 RM-20261021003 AC-40834B：2000 × 42、DisCount 1.05 → 金額 84000（折扣不乘入）
        self.assertEqual(er.calc_line_amounts(2000, 42, "0.05")[0], Decimal(84000))
        # Andy 的 RM-20261030002 7025-828：3 × 1500 = 4500、稅 225
        self.assertEqual(er.calc_line_amounts(3, 1500, "0.05"), (Decimal(4500), Decimal(225)))


class DiscountTests(unittest.TestCase):
    def test_same_price_keeps_po_discount(self):
        self.assertEqual(er.calc_discount(1200, 1200, 1), Decimal(1))
        self.assertEqual(er.calc_discount("3.39", "3.39", "1.0"), Decimal(1))
        self.assertEqual(er.calc_discount(42, 42, "1.05"), Decimal("1.05"))  # RM-20261021003

    def test_zero_or_missing_po_discount_is_one(self):
        self.assertEqual(er.calc_discount(5, 5, 0), Decimal(1))
        self.assertEqual(er.calc_discount(5, 5, None), Decimal(1))
        self.assertEqual(er.calc_discount(6, 5, 0), Decimal("1.2"))

    def test_changed_price_is_price_over_po_price(self):
        self.assertEqual(er.calc_discount(1500, 1200, 1), Decimal("1.25"))  # Andy 的 RM-20261030002 7025-828
        self.assertEqual(er.calc_discount("39.5", "37.5", "0.7811"), Decimal("0.8228"))  # RM-20260929001 EC-60042A
        self.assertEqual(er.calc_discount("25.5", 24, 1), Decimal("1.0625"))
        self.assertEqual(er.calc_discount(1, 3, 1), Decimal("0.3333"))  # 4 位小數四捨五入
        self.assertEqual(er.calc_discount(2, 3, 1), Decimal("0.6667"))

    def test_zero_po_price_keeps_po_discount(self):
        self.assertEqual(er.calc_discount(10, 0, 1), Decimal(1))

    def test_rm_date_validation(self):
        self.assertEqual(er.parse_rm_date(None, 20261030), 20261030)
        self.assertEqual(er.parse_rm_date("2026-11-02", 20261030), 20261102)
        for bad in (20261340, 20260230, "abc", 2026102):
            with self.assertRaises(er.ReceiveValidationError):
                er.parse_rm_date(bad, 20261030)


# ── 假 ERP ───────────────────────────────────────────────────────────────────

def _lc(row):
    return {k.lower(): v for k, v in row.items()}


class FakeErp:
    def __init__(self, db_name="CHIComp13"):
        self.db_name = db_name
        self.tables = {}
        self.executed = []  # (sql, params)
        self.committed = False
        self.rolled_back = False
        self.fail_on = None  # 子字串：包含它的 SQL 丟例外
        self._snapshot = None

    def table(self, name):
        return self.tables.setdefault(name, [])

    def connect(self):
        self._snapshot = copy.deepcopy(self.tables)
        return FakeConn(self)

    def inserted(self, table):
        return [i for i in self.executed if i[0].startswith(f"INSERT INTO dbo.{table} ")]

    def sql_text(self):
        return "\n".join(s for s, _ in self.executed)


class FakeConn:
    def __init__(self, erp):
        self.erp = erp

    def cursor(self):
        return FakeCursor(self.erp)

    def commit(self):
        self.erp.committed = True

    def rollback(self):
        self.erp.rolled_back = True
        self.erp.tables = copy.deepcopy(self.erp._snapshot)

    def close(self):
        pass


COND = re.compile(r"(?:LEN\((\w+)\)|\[?(\w+)\]?) (=|LIKE) (%s|\d+)")


class FakeCursor:
    def __init__(self, erp):
        self.erp = erp
        self.rows = []
        self.description = None
        self.rowcount = 0

    def _match(self, rows, where, params):
        params = list(params)
        for part in where.split(" AND "):
            m = COND.fullmatch(part.strip())
            assert m, f"fake 看不懂條件：{part}"
            len_col, col, op, rhs = m.groups()
            val = params.pop(0) if rhs == "%s" else int(rhs)
            if len_col:
                rows = [r for r in rows if len(str(_lc(r).get(len_col.lower(), ""))) == val]
            elif op == "LIKE":
                rows = [r for r in rows if str(_lc(r).get(col.lower(), "")).startswith(val.rstrip("%"))]
            else:
                rows = [r for r in rows if str(_lc(r).get(col.lower())) == str(val)]
        return rows

    def execute(self, sql, params=None):
        sql = " ".join(sql.split())
        params = tuple(params or ())
        e = self.erp
        e.executed.append((sql, params))
        if e.fail_on and e.fail_on in sql:
            raise RuntimeError("boom secret-pw")
        if sql == "SELECT DB_NAME()":
            self.rows, self.description = [(e.db_name,)], [("",)]
        elif "FROM sys.columns" in sql:
            table = params[0].split(".", 1)[1]
            self.rows = [(c, 0, 0) for c in schema.DEFAULTS[table]]
            self.description = [("name",), ("is_identity",), ("is_computed",)]
        elif sql.startswith("INSERT INTO"):
            m = re.match(r"INSERT INTO dbo\.(\w+) \((.*?)\) VALUES", sql)
            cols = [c.strip("[]") for c in m.group(2).split(", ")]
            e.table(m.group(1)).append(dict(zip(cols, params)))
            self.rowcount = 1
        elif sql.startswith("UPDATE"):
            m = re.match(r"UPDATE dbo\.(\w+) SET (.*?) WHERE (.*)", sql)
            set_cols = re.findall(r"\[(\w+)\] = %s", m.group(2))
            hit = self._match(e.table(m.group(1)), m.group(3), params[len(set_cols):])
            for r in hit:
                low = {k.lower(): k for k in r}
                for c, v in zip(set_cols, params):
                    r[low.get(c.lower(), c)] = v
            self.rowcount = len(hit)
        elif "FROM ordBillSub s JOIN ordBillMain m" in sql:
            self.description = [(n,) for n in "BillNO RowNO BillDate CustomerID ShortName FullName ProdID ProdName "
                                "Quantity QtyRemain Price TaxRate Unit CurrID Discount".split()]
            self.rows = []
            for s in e.table("ordBillSub"):
                m = next(x for x in e.table("ordBillMain") if x["BillNO"] == s["BillNO"])
                c = next((x for x in e.table("comCustomer") if x["ID"] == m["CustomerID"]), {})
                if m["BillStatus"] == 0 and s["QtyRemain"] > 0:
                    self.rows.append((s["BillNO"], s["RowNO"], m["BillDate"], m["CustomerID"], c.get("ShortName", ""),
                                      c.get("FullName", ""), s["ProdID"], s["ProdName"], s["Quantity"], s["QtyRemain"],
                                      s["Price"], s["TaxRate"], s["Unit"], m["CurrID"], s["Discount"]))
        else:
            m = re.match(r"SELECT (.+?) FROM (?:dbo\.)?(\w+)(?: WITH \(UPDLOCK, HOLDLOCK\))?"
                         r"(?: WHERE (.+?))?(?: ORDER BY .+)?$", sql)
            assert m, f"fake 看不懂：{sql}"
            cols, table, where = m.groups()
            rows = self._match(e.table(table), where, params) if where else list(e.table(table))
            if cols.startswith("MAX("):
                col = cols[4:-1]
                vals = [str(_lc(r)[col.lower()]) for r in rows]
                self.rows, self.description = [(max(vals) if vals else None,)], [("",)]
            elif cols == "*":
                self.description = [(k,) for k in (rows[0] if rows else schema.DEFAULTS.get(table, {}))]
                self.rows = [tuple(r.values()) for r in rows]
            elif cols == "1":
                self.rows, self.description = [(1,)] * len(rows), [("",)]
            else:
                names = [c.split(".")[-1].strip() for c in cols.split(",")]
                self.description = [(n,) for n in names]
                self.rows = [tuple(_lc(r).get(n.lower()) for n in names) for r in rows]

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return list(self.rows)


def po_main(no, vendor="CS007", status=0, **kw):
    row = {"Flag": 4, "BillNO": no, "BillDate": 20261029, "CustomerID": vendor, "AddressID": "001", "ZipCode": "105",
           "CustAddress": "台北市", "SalesMan": "R022", "DepartID": "D010", "CurrID": "NTD", "ExchRate": 1,
           "BillStatus": status, "PriceOfTax": True, "GatherStyle": 2, "GatherDelay": 6, "CheckStyle": 2,
           "CheckDelay": 3, "GatherOther": "", "CheckOther": "", "LinkMan": "", "LinkTelephone": "",
           "LinkManProf": "", "EndacaseDate": 0}
    row.update(kw)
    return row


def po_sub(no, row_no, prod, qty, remain=None, price=24, **kw):
    row = {"Flag": 4, "BillNO": no, "RowNO": row_no, "ProdID": prod, "ProdName": f"{prod} 名", "Quantity": Decimal(qty),
           "QtyRemain": Decimal(qty if remain is None else remain), "Price": Decimal(price), "TaxRate": Decimal("0.05"),
           "Discount": 1, "Unit": ""}
    row.update(kw)
    return row


def params(by_ware, digits, dot, describe="A"):
    # ComDefDescribe 照 Comp13（'A'）；Comp13 沒有 CreateAccByFund
    return [{"UserID": "", "ParamName": n, "paramValue": str(v)}
            for n, v in (("CostByWare", by_ware), ("ComCostDigs", digits), ("comCostDot", dot), ("ComDefDescribe", describe))]


def make_erp(db_name="CHIComp13"):
    erp = FakeErp(db_name)
    erp.tables = {
        "ordBillMain": [po_main("PO-1"), po_main("PO-2"), po_main("PO-X", vendor="P0087"), po_main("PO-CLOSED", status=1)],
        "ordBillSub": [
            po_sub("PO-1", 1, "AC-1", 100), po_sub("PO-1", 2, "AC-2", 50),
            po_sub("PO-2", 1, "AC-1", 10, price=24), po_sub("PO-X", 1, "AC-3", 5),
            po_sub("PO-CLOSED", 1, "AC-1", 5),
        ],
        "comCustomer": [{"Flag": 2, "ID": "CS007", "ShortName": "甲", "FullName": "甲公司"}],
        "comCustTrade": [{"Flag": 2, "ID": "CS007", "DayOfClose": 31, "InvoiceStyle": 1, "LatelyTradeDate": 0},
                         {"Flag": 2, "ID": "P0087", "DayOfClose": 25, "InvoiceStyle": 1, "LatelyTradeDate": 0}],
        "comWareHouse": [{"WareHouseID": "001"}],
        "comProduct": [{"ProdID": p, "CTotalCost": Decimal(5447), "LatestPurchDate": 0} for p in ("AC-1", "AC-2", "AC-3")],
        "comWareAmount": [{"ProdID": "AC-2", "WareID": "001", "Quantity": Decimal(10), "TotalCost": Decimal(100),
                           "Cost": Decimal(10), "BCQty": Decimal(10), "LatestPurchDate": 0}],
        "StkYearMonthQty": [{"YearMonth": 202610, "ProdID": "AC-2", "WareID": "001", "Quantity": Decimal(10)}],
        "stkYearMonthAvg": [], "comCustAccounts": [{"Flag": 2, "SysID": 2, "ID": "CS007", "CurrID": "NTD",
                                                    "CurReceivable": Decimal(2520), "LocCurReceivable": Decimal(2520)}],
        # Andy 當天已有無前綴的 20261030001
        "comParams": params(1, 5, 0),
        "ordExamineMain": [{"Flag": 5, "ExamineNO": "20261030001"}, {"Flag": 6, "ExamineNO": "20261030001"}],
        "stkBillMain": [{"Flag": 100, "BillNO": "20261030001"}],
        "comBillAccounts": [{"Flag": 100, "SysID": 2, "FundBillNo": "20261030001"}],
    }
    return erp


class ErpCase(unittest.TestCase):
    def setUp(self):
        clean = {k: v for k, v in os.environ.items() if not k.startswith(("ERP_SQL_WRITE", "ERP_SQL_TEST", "ERP_WRITE", "ERP_PO", "ERP_RECEIVE"))}
        clean.update(ENV)
        p = patch.dict(os.environ, clean, clear=True)
        p.start()
        self.addCleanup(p.stop)
        self.erp = make_erp()
        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(db._CREATE_SQL)

        @contextmanager
        def temp_conn():
            try:
                yield self.conn
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

        for p in (
            patch.object(db, "get_conn", temp_conn),
            patch.object(ep, "_connect_write", lambda creds: self.erp.connect()),
            patch.object(er, "local_now", lambda: NOW),
            patch.object(erp_stock, "get_settings", lambda: {
                "server": "s", "port": 1433, "database": "CHIComp03", "ware_id": "001",
                "timeout": 5.0, "encryption": "off", "tds_version": "7.3"}),
        ):
            p.start()
            self.addCleanup(p.stop)

    def req(self, lines=None, **kw):
        return {"lines": lines or [{"po_no": "PO-1", "row_no": 1, "qty": 100}], **kw}

    def rows(self, table):
        return self.erp.tables[table]


class PlanTests(ErpCase):
    def test_preview_numbers_dates_and_rows_without_writes(self):
        r = er.preview_receive(self.req())
        self.assertEqual((r["im_no"], r["qm_no"], r["rm_no"]), ("IM-20261030002", "QM-20261030002", "RM-20261030002"))
        self.assertEqual(r["terms"], {"AccMonth": 202610, "PrepayDay": 20261106, "EncashDay": 20261109})
        self.assertEqual(r["totals"], {"sum_qty": 100.0, "sum_amount": 2400.0, "sum_tax": 120.0, "total": 2520.0,
                                       "local_amount": 2400.0, "local_tax": 120.0, "local_total": 2520.0})
        self.assertTrue(r["numbers_estimated"])
        self.assertEqual(set(r["rows"]), {"ordExamineMain", "ordExamineSub", "stkBillMain", "stkBillSub",
                                          "comBillAccounts", "comProdRec", "StkYearMonthQty", "stkYearMonthAvg",
                                          "comWareAmount", "comChangeLog"})
        self.assertEqual(r["rows"]["stkBillSub"][0]["StkMlAmount"], 2400.0)
        self.assertFalse(self.erp.inserted("ordExamineMain") or self.erp.committed)
        self.assertNotIn("UPDLOCK", self.erp.sql_text())

    def serials(self, today=20261030, rm_date=20261030):
        return er.next_receive_serials(FakeCursor(self.erp), ("IM-", "QM-", "RM-"), today, rm_date, False)

    def test_serial_per_type_and_prefixes(self):
        pre = ("IM-", "QM-", "RM-")
        # 無前綴的既有單號（Andy 手動鏈）也算進去：各類 001 → 002
        self.assertEqual(self.serials(), {"im": 2, "qm": 2, "rm": 2})
        # 只影響自己那一類
        self.rows("stkBillMain").append({"Flag": 100, "BillNO": "20261030002"})
        self.assertEqual(self.serials(), {"im": 2, "qm": 2, "rm": 3})
        self.rows("ordExamineMain").append({"Flag": 6, "ExamineNO": "QM-20261030005"})
        self.assertEqual(self.serials(), {"im": 2, "qm": 6, "rm": 3})
        # 應付帳款 comBillAccounts 也算進 RM
        self.rows("comBillAccounts").append({"Flag": 100, "SysID": 2, "FundBillNo": "20261030009"})
        self.assertEqual(self.serials(), {"im": 2, "qm": 6, "rm": 10})
        self.rows("stkBillMain").append({"Flag": 100, "BillNO": "RM-20261030011"})
        self.assertEqual(self.serials(), {"im": 2, "qm": 6, "rm": 12})
        # 其他 Flag / SysID 不算
        self.rows("ordExamineMain").append({"Flag": 7, "ExamineNO": "IM-20261030050"})
        self.rows("comBillAccounts").append({"Flag": 100, "SysID": 1, "FundBillNo": "RM-20261030060"})
        self.assertEqual(self.serials(), {"im": 2, "qm": 6, "rm": 12})
        self.assertEqual(er.make_numbers(pre, 20261030, 20261102, {"im": 4, "qm": 5, "rm": 9}),
                         {"im_no": "IM-20261030004", "qm_no": "QM-20261030005", "rm_no": "RM-20261102009"})
        self.assertEqual(er.make_numbers(pre, 20261030, 20261102, 4),
                         {"im_no": "IM-20261030004", "qm_no": "QM-20261030004", "rm_no": "RM-20261102004"})
        self.assertEqual(er.number_prefixes("CHIComp13"), pre)
        self.assertEqual(er.number_prefixes("CHIComp99"), pre)

    def test_serial_today_case_rm_gaps_ignored(self):
        # 今天（公司3）：IM / QM 001–005；RM 001、003、004、005（002 已刪除）→ 三張都是 006
        for n in range(1, 6):
            self.rows("ordExamineMain").extend([{"Flag": 5, "ExamineNO": f"IM-20261030{n:03d}"},
                                                {"Flag": 6, "ExamineNO": f"QM-20261030{n:03d}"}])
        for n in (1, 3, 4, 5):
            self.rows("stkBillMain").append({"Flag": 100, "BillNO": f"RM-20261030{n:03d}"})
            self.rows("comBillAccounts").append({"Flag": 100, "SysID": 2, "FundBillNo": f"RM-20261030{n:03d}"})
        self.assertEqual(self.serials(), {"im": 6, "qm": 6, "rm": 6})
        r = er.preview_receive(self.req())
        self.assertEqual((r["im_no"], r["qm_no"], r["rm_no"]), ("IM-20261030006", "QM-20261030006", "RM-20261030006"))
        self.assertEqual(r["numbers"], {"im_no": "IM-20261030006", "qm_no": "QM-20261030006", "rm_no": "RM-20261030006"})

    def test_serial_rm_differs_from_im(self):
        # 正航手開了 RM-…007（沒有對應 IM / QM）→ IM / QM 002、RM 008，連結照樣 IM → QM → RM
        self.rows("stkBillMain").append({"Flag": 100, "BillNO": "RM-20261030007"})
        self.rows("ordExamineMain").append({"Flag": 5, "ExamineNO": "IM-20261030003"})
        r = er.create_receive(self.req(), "t", "1.2.3.4")
        self.assertEqual((r["im_no"], r["qm_no"], r["rm_no"]), ("IM-20261030004", "QM-20261030002", "RM-20261030008"))
        self.assertEqual(r["number_attempts"], 1)
        qm_sub = [x for x in self.rows("ordExamineSub") if x["Flag"] == 6 and x["ExamineNO"] == "QM-20261030002"]
        self.assertTrue(qm_sub and all(x["FromNO"] == "IM-20261030004" for x in qm_sub))
        im_sub = [x for x in self.rows("ordExamineSub") if x["Flag"] == 5 and x["ExamineNO"] == "IM-20261030004"]
        self.assertTrue(im_sub and all(x["FromNO"] == "PO-1" for x in im_sub))
        rec = [x for x in self.rows("comProdRec") if x["BillNO"] == "RM-20261030008"]
        self.assertTrue(rec and all(x["FromNO"] == "QM-20261030002" for x in rec))
        self.assertTrue(self.erp.committed)

    def test_serial_two_dates_each_type_uses_own_date(self):
        # 進貨日 11/02：RM 只看 11/02，IM / QM 只看今天
        self.rows("stkBillMain").append({"Flag": 100, "BillNO": "RM-20261102007"})
        self.rows("ordExamineMain").append({"Flag": 5, "ExamineNO": "IM-20261102020"})
        self.assertEqual(self.serials(20261030, 20261102), {"im": 2, "qm": 2, "rm": 8})
        self.assertEqual(self.serials(20261030, 20261030), {"im": 2, "qm": 2, "rm": 2})

    def test_serial_exhausted(self):
        self.rows("stkBillMain").append({"Flag": 100, "BillNO": "RM-20261030999"})
        with self.assertRaises(er.ReceiveValidationError):
            self.serials()
        self.rows("stkBillMain").pop()
        self.rows("ordExamineMain").append({"Flag": 6, "ExamineNO": "QM-20261030999"})
        with self.assertRaises(er.ReceiveValidationError):
            self.serials()

    def test_serial_malformed_raises(self):
        self.rows("stkBillMain").append({"Flag": 100, "BillNO": "RM-20261030abc"})
        with self.assertRaises(ep.PoSchemaError):
            self.serials()

    def test_existing_numbers_check(self):
        cur = FakeCursor(self.erp)
        nums = {"im_no": "IM-20261030002", "qm_no": "QM-20261030002", "rm_no": "RM-20261030002"}
        self.assertEqual(er.existing_numbers(cur, nums), [])
        self.rows("comBillAccounts").append({"Flag": 100, "SysID": 2, "FundBillNo": "RM-20261030002"})
        self.rows("ordExamineMain").append({"Flag": 6, "ExamineNO": "QM-20261030002"})
        self.assertEqual(er.existing_numbers(cur, nums), ["QM-20261030002", "RM-20261030002"])

    def test_duplicate_key_detection(self):
        self.assertTrue(er.is_duplicate_key_error(Exception(2627, b"Violation of PRIMARY KEY constraint 'PK_stkBillMain'")))
        self.assertTrue(er.is_duplicate_key_error(Exception((2601, b"Cannot insert duplicate key row"))))
        self.assertTrue(er.is_duplicate_key_error(Exception("Cannot insert duplicate key in object 'dbo.stkBillMain'")))
        self.assertFalse(er.is_duplicate_key_error(Exception(20009, b"Unable to connect")))
        self.assertFalse(er.is_duplicate_key_error(RuntimeError("boom")))

    def test_retry_when_precheck_finds_number_taken(self):
        # 第一次選號（模擬讀到舊資料）選到已存在的 RM-…001 → 寫入前檢查擋下、rollback、重選 002
        self.rows("stkBillMain").append({"Flag": 100, "BillNO": "RM-20261030001"})
        real = er.next_receive_serials
        calls = []

        def stale_first(*a, **kw):
            calls.append(1)
            return {"im": 1, "qm": 1, "rm": 1} if len(calls) == 1 else real(*a, **kw)

        with patch.object(er, "next_receive_serials", stale_first):
            r = er.create_receive(self.req(), "t", "1.2.3.4")
        self.assertEqual(len(calls), 2)
        self.assertEqual(r["number_attempts"], 2)
        self.assertEqual((r["im_no"], r["qm_no"], r["rm_no"]), ("IM-20261030002", "QM-20261030002", "RM-20261030002"))
        self.assertTrue(self.erp.rolled_back and self.erp.committed)
        self.assertEqual(len([x for x in self.rows("stkBillMain") if x["BillNO"] == "RM-20261030002"]), 1)
        # 既有 001 沒被動到
        self.assertEqual(self.rows("stkBillMain")[0], {"Flag": 100, "BillNO": "20261030001"})

    def test_retry_on_duplicate_key_during_insert(self):
        # 寫入時正航剛好手開了 RM-…002（重複索引 2627）→ rollback、重選 → RM-…003，IM / QM 仍 002
        real_exec = er._execute_plan
        state = {"n": 0}
        erp = self.erp

        def racing(wcur, plan):
            state["n"] += 1
            if state["n"] == 1:
                row = {"Flag": 100, "BillNO": plan["numbers"]["rm_no"]}
                erp._snapshot["stkBillMain"].append(dict(row))  # 別人已 commit：rollback 後仍在
                raise Exception(2627, b"Violation of PRIMARY KEY constraint 'PK_stkBillMain'. secret-pw")
            return real_exec(wcur, plan)

        with patch.object(er, "_execute_plan", racing):
            r = er.create_receive(self.req(), "t", "1.2.3.4")
        self.assertEqual(state["n"], 2)
        self.assertEqual(r["number_attempts"], 2)
        self.assertEqual((r["im_no"], r["qm_no"], r["rm_no"]), ("IM-20261030002", "QM-20261030002", "RM-20261030003"))
        rec = [x for x in self.rows("comProdRec") if x["BillNO"] == "RM-20261030003"]
        self.assertTrue(rec and all(x["FromNO"] == "QM-20261030002" for x in rec))

    def test_retry_gives_up_after_three_attempts(self):
        def always_dup(wcur, plan):
            raise Exception(2627, b"Violation of PRIMARY KEY constraint")

        with patch.object(er, "_execute_plan", always_dup):
            with self.assertRaises(ep.ErpUnavailable) as cm:
                er.create_receive(self.req(), "t", "1.2.3.4")
        self.assertIn("3 次撞號", str(cm.exception))
        self.assertFalse(self.erp.committed)
        self.assertFalse(self.erp.inserted("stkBillMain"))

    def test_non_duplicate_error_not_retried(self):
        self.erp.fail_on = "INSERT INTO dbo.stkBillMain"
        with self.assertRaises(ep.ErpUnavailable) as cm:
            er.create_receive(self.req(), "t", "1.2.3.4")
        self.assertIn("已 rollback", str(cm.exception))
        self.assertEqual(len(self.erp.inserted("stkBillMain")), 1)
        self.assertFalse(self.erp.committed)

    def test_lock_hint_only_when_locking(self):
        er.create_receive(self.req(), "t", "1.2.3.4")
        text = self.erp.sql_text()
        for t in ("ordBillMain", "ordBillSub", "comWareAmount", "stkBillMain", "comCustTrade"):
            self.assertRegex(text, rf"FROM {t} WITH \(UPDLOCK, HOLDLOCK\)")

    def test_rm_date_differs_each_type_own_date(self):
        # v2026.10.30.15：IM / QM 看今天、RM 只看進貨日（不再取兩個日期的最大共用號）
        self.rows("stkBillMain").append({"Flag": 100, "BillNO": "20261102004"})
        r = er.preview_receive(self.req(rm_date=20261102))
        self.assertEqual((r["im_no"], r["qm_no"], r["rm_no"]), ("IM-20261030002", "QM-20261030002", "RM-20261102005"))
        self.assertTrue(any(w["code"] == "rm_date_not_today" for w in r["warnings"]))
        self.assertEqual(r["terms"]["AccMonth"], 202611)


class CreateTests(ErpCase):
    def test_single_po_chain_matches_andy(self):
        r = er.create_receive(self.req(), "tester", "10.0.0.1")
        self.assertTrue(r["ok"] and self.erp.committed)
        n = "RM-20261030002"
        im_no, qm_no = "IM-20261030002", "QM-20261030002"
        self.assertEqual((r["im_no"], r["qm_no"], r["rm_no"]), (im_no, qm_no, n))
        im = [x for x in self.rows("ordExamineMain") if x["ExamineNO"] in (im_no, qm_no)]
        self.assertEqual(sorted(x["Flag"] for x in im), [5, 6])
        for x in im:
            self.assertEqual((x["CustomerID"], x["Examiner"], x["DepartID"], x["HasCheck"], x["ExamineDate"]),
                             ("CS007", "R022", "D010", True, 20261030))
            self.assertEqual((x["Maker"], x["MakerID"]), ("Andy", "017"))
        subs = {x["Flag"]: x for x in self.rows("ordExamineSub") if x["ExamineNO"] in (im_no, qm_no)}
        self.assertEqual((subs[5]["TranType"], subs[5]["srcFrom"], subs[5]["FromNO"], subs[5]["FromRow"]), (304, 304, "PO-1", 1))
        self.assertEqual((subs[6]["TranType"], subs[6]["srcFrom"], subs[6]["FromNO"], subs[6]["FromRow"]), (306, 304, im_no, 1))
        for s in subs.values():
            self.assertEqual((s["ExmineType"], s["QtyRemain"], s["Quantity"], s["IsOdd"]), ("A1", 0, Decimal(100), True))
        stk = next(x for x in self.rows("stkBillMain") if x["BillNO"] == n)
        self.assertEqual((stk["SumAmtATax"], stk["SumNum"], stk["GatherStyle"], stk["GatherDelay"], stk["CheckStyle"],
                          stk["CheckDelay"], stk["Detail"], stk["BillStatus"], stk["Maker"]),
                         (Decimal(2520), Decimal(100), 2, 6, 2, 3, "A", 1, ""))
        sub = next(x for x in self.rows("stkBillSub") if x["BillNO"] == n)
        self.assertEqual((sub["StkMlAmount"], sub["LocalPayment"], sub["Amount"], sub["Price"]), (Decimal(2400), 0, 0, 0))
        acc = next(x for x in self.rows("comBillAccounts") if x["FundBillNo"] == n)
        self.assertEqual((acc["Total"], acc["Tax"], acc["LocalTotal"], acc["AccMonth"], acc["PrepayDay"], acc["EncashDay"],
                          acc["DeptID"], acc["InvoStyle"], acc["Salesman"], acc["CashPayStyle"], acc["VisaPayStyle"],
                          acc["CostFlag"], acc["InvoiceNo"], acc["AddrID"], acc["ZipCode"], acc["BillDate"]),
                         (Decimal(2400), Decimal(120), Decimal(2400), 202610, 20261106, 20261109, "D010", 1, "R022",
                          "001", "002", 100, "", "001", "105", 20261030))
        rec = next(x for x in self.rows("comProdRec") if x["BillNO"] == n)
        self.assertEqual((rec["TranType"], rec["FromNO"], rec["FromRow"], rec["WareID"], rec["Amount"], rec["MLAmount"],
                          rec["CostForAcc"], rec["TaxAmt"], rec["MLTaxAmt"], rec["QtyRemain"], rec["UnitRelation"],
                          rec["DisCount"], rec["CostAvg"]),
                         (205, qm_no, 1, "001", Decimal(2400), Decimal(2400), Decimal(2400), Decimal(120), Decimal(120),
                          Decimal(100), 1, 1, Decimal(24)))

    def test_rollups(self):
        er.create_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 100}, {"po_no": "PO-1", "row_no": 2, "qty": 20}]), "t", "")
        po1 = {x["RowNO"]: x for x in self.rows("ordBillSub") if x["BillNO"] == "PO-1"}
        self.assertEqual((po1[1]["QtyRemain"], po1[2]["QtyRemain"]), (0, Decimal(30)))
        main = next(x for x in self.rows("ordBillMain") if x["BillNO"] == "PO-1")
        self.assertEqual(main["BillStatus"], 0)  # 第 2 列未收完，不結案
        ware = {(x["ProdID"], x["WareID"]): x for x in self.rows("comWareAmount")}
        self.assertEqual((ware[("AC-1", "001")]["Quantity"], ware[("AC-1", "001")]["TotalCost"], ware[("AC-1", "001")]["Cost"],
                          ware[("AC-1", "001")]["BCQty"], ware[("AC-1", "001")]["LatestPurchDate"]),
                         (Decimal(100), Decimal(2400), Decimal(24), Decimal(100), 20261030))
        w2 = ware[("AC-2", "001")]  # 既有 10 / 100 + 20 × 24
        self.assertEqual((w2["Quantity"], w2["TotalCost"], w2["BCQty"]), (Decimal(30), Decimal(580), Decimal(30)))
        self.assertEqual(w2["Cost"], 580 / 30)  # CostByWare=1、comCostDot=0：完整浮點數
        prod = {x["ProdID"]: x for x in self.rows("comProduct")}
        self.assertEqual((prod["AC-1"]["CTotalCost"], prod["AC-1"]["LatestPurchDate"]), (Decimal(7847), 20261030))
        ym = {x["ProdID"]: x["Quantity"] for x in self.rows("StkYearMonthQty")}
        self.assertEqual((ym["AC-1"], ym["AC-2"]), (Decimal(100), Decimal(30)))
        avg = self.rows("stkYearMonthAvg")
        self.assertEqual({(x["ProdID"], x["WareID"], x["BatchID"], x["AtLastQuan"]) for x in avg},
                         {("AC-1", "001", "", Decimal(100)), ("AC-2", "001", "", Decimal(30))})  # 依倉庫：進貨後該倉數量
        trade = next(x for x in self.rows("comCustTrade") if x["ID"] == "CS007")
        self.assertEqual(trade["LatelyTradeDate"], 20261030)
        acct = self.rows("comCustAccounts")[0]
        self.assertEqual((acct["CurReceivable"], acct["LocCurReceivable"]), (Decimal(2520 + 2520 + 504), Decimal(5544)))

    def test_missing_accounts_row_inserted(self):
        self.erp.tables["comCustAccounts"] = []
        er.create_receive(self.req(), "t", "")
        acct = self.rows("comCustAccounts")[0]
        self.assertEqual((acct["ID"], acct["CurrID"], acct["CurReceivable"], acct["StartExchRate"]), ("CS007", "NTD", Decimal(2520), 1))

    def test_po_closes_when_all_lines_zero_and_changelog(self):
        er.create_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 100}, {"po_no": "PO-1", "row_no": 2, "qty": 50}]), "t", "9.9.9.9")
        main = next(x for x in self.rows("ordBillMain") if x["BillNO"] == "PO-1")
        self.assertEqual((main["BillStatus"], main["EndacaseDate"]), (1, 20261030))
        logs = self.rows("comChangeLog")
        self.assertEqual([(x["ProgID"], x["PKValue"], x["Action"]) for x in logs],
                         [("ChiOrder.OrdGet", "IM-20261030002", 1), ("ChiOrder.OrdExamIn", "QM-20261030002", 1),
                          ("ChiStock.Buy", "RM-20261030002", 1), ("CHIOrder.Purchase", "PO-1", 9)])
        self.assertEqual(logs[3]["ActionName"], "進貨憑單RM-20261030002過賬單況為已結案")
        self.assertEqual((logs[0]["UserName"], logs[0]["IPAddr"], logs[0]["WinLang"]), ("017", "9.9.9.9", 1))

    def test_batch_multi_po_rows_and_links(self):
        r = er.create_receive(self.req([
            {"po_no": "PO-2", "row_no": 1, "qty": 4}, {"po_no": "PO-1", "row_no": 2, "qty": 5}, {"po_no": "PO-1", "row_no": 1, "qty": 6}]), "t", "")
        n = r["rm_no"]
        for flag in (5, 6):
            no = r["im_no"] if flag == 5 else r["qm_no"]
            subs = sorted((x for x in self.rows("ordExamineSub") if x["Flag"] == flag and x["ExamineNO"] == no), key=lambda x: x["RowNO"])
            self.assertEqual([x["RowNO"] for x in subs], [1, 2, 3])
            expect = [("PO-2", 1), ("PO-1", 2), ("PO-1", 1)] if flag == 5 else [(r["im_no"], 1), (r["im_no"], 2), (r["im_no"], 3)]
            self.assertEqual([(x["FromNO"], x["FromRow"]) for x in subs], expect)
        self.assertEqual(len([x for x in self.rows("ordExamineMain") if x["ExamineNO"] in (r["im_no"], r["qm_no"])]), 2)
        self.assertTrue(all(x["FromNO"] == r["qm_no"] for x in self.rows("comProdRec") if x["BillNO"] == n))
        self.assertEqual(len(self.rows("stkBillSub")), 3)
        recs = sorted((x for x in self.rows("comProdRec") if x["BillNO"] == n), key=lambda x: x["RowNO"])
        self.assertEqual([(x["ProdID"], x["FromRow"]) for x in recs], [("AC-1", 1), ("AC-2", 2), ("AC-1", 3)])
        ware = next(x for x in self.rows("comWareAmount") if x["ProdID"] == "AC-1")
        self.assertEqual(ware["Quantity"], Decimal(10))  # 兩列同料號合併成一次更新

    def test_rm_date_in_rows(self):
        r = er.create_receive(self.req(rm_date=20261102), "t", "")
        # 11/02 還沒有任何進貨單 → RM-20261102001；IM 照今天 002
        self.assertEqual((r["im_no"], r["rm_no"]), ("IM-20261030002", "RM-20261102001"))
        acc = next(x for x in self.rows("comBillAccounts") if x["FundBillNo"] == "RM-20261102001")
        self.assertEqual((acc["BillDate"], acc["AccMonth"], acc["PrepayDay"]), (20261102, 202611, 20261206))
        sub = next(x for x in self.rows("ordExamineSub") if x["ExamineNO"] == "IM-20261030002")
        self.assertEqual(sub["ExamineDate"], 20261030)
        self.assertEqual(next(x for x in self.rows("StkYearMonthQty") if x["ProdID"] == "AC-1")["YearMonth"], 202611)
        main = next(x for x in self.rows("ordBillMain") if x["BillNO"] == "PO-1")
        self.assertEqual(main["EndacaseDate"], 0)  # PO-1 第 2 列還沒收

    def test_price_override(self):
        r = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 10, "price": 25.5}]), "t", "")
        self.assertEqual(r["totals"]["sum_amount"], 255.0)
        self.assertTrue(any(w["code"] == "price_diff" for w in r["warnings"]))
        rec = next(x for x in self.rows("comProdRec") if x["BillNO"] == r["rm_no"])
        self.assertEqual((rec["Price"], rec["DisCount"], rec["Amount"]), (Decimal("25.5"), Decimal("1.0625"), Decimal(255)))
        sub = next(x for x in self.rows("stkBillSub") if x["BillNO"] == r["rm_no"])
        self.assertEqual((sub["Price"], sub["Discount"]), (0, 0))  # 正航進貨明細 stkBillSub 不放單價 / 折扣

    def test_andy_price_change_discount_and_cost(self):
        # 照 Andy 的 RM-20261030002：採購單 1200 → 實際 1500（3 個）→ DisCount 1.25、金額 4500、稅 225
        self.erp.tables["ordBillSub"].append(po_sub("PO-1", 3, "AC-3", 3, price=1200))
        r = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 3, "qty": 3, "price": 1500}]), "t", "")
        self.assertEqual((r["totals"]["sum_amount"], r["totals"]["sum_tax"]), (4500.0, 225.0))
        rec = next(x for x in self.rows("comProdRec") if x["BillNO"] == r["rm_no"])
        self.assertEqual((rec["Price"], rec["SPrice"], rec["MLPrice"], rec["DisCount"], rec["Amount"], rec["CostForAcc"]),
                         (Decimal(1500), Decimal(1500), Decimal(1500), Decimal("1.25"), Decimal(4500), Decimal(4500)))
        for x in self.rows("ordExamineSub"):
            if x["ExamineNO"] in (r["im_no"], r["qm_no"]):
                self.assertNotIn("Discount", x)

    def test_po_discount_not_multiplied_into_amount(self):
        self.erp.tables["ordBillSub"].append(po_sub("PO-1", 3, "AC-3", 2000, price=42, Discount=Decimal("1.05")))
        r = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 3, "qty": 2000}]), "t", "")
        rec = next(x for x in self.rows("comProdRec") if x["BillNO"] == r["rm_no"])
        self.assertEqual((rec["DisCount"], rec["Amount"], rec["TaxAmt"]), (Decimal("1.05"), Decimal(84000), Decimal(4200)))

    def test_no_forbidden_tables_touched(self):
        er.create_receive(self.req(), "t", "")
        text = self.erp.sql_text()
        for name in FORBIDDEN:
            self.assertNotIn(name, text)
        touched = {m.group(1) for m in re.finditer(r"(?:INSERT INTO|UPDATE) dbo\.(\w+)", text)}
        self.assertTrue(touched <= {"ordExamineMain", "ordExamineSub", "stkBillMain", "stkBillSub", "comBillAccounts",
                                    "comProdRec", "ordBillSub", "ordBillMain", "comWareAmount", "comProduct",
                                    "StkYearMonthQty", "stkYearMonthAvg", "comCustTrade", "comCustAccounts", "comChangeLog"}, touched)
        updates = " ".join(sql for sql, _ in self.erp.executed if sql.startswith("UPDATE")).lower()
        self.assertNotIn("latestindate", updates)

    def test_history_logged(self):
        r = er.create_receive(self.req(client_token="tok1"), "tester", "1.1.1.1")
        h = er.list_history()
        self.assertEqual((h[0]["rm_no"], h[0]["status"], h[0]["vendor_id"], h[0]["total"]), (r["rm_no"], "ok", "CS007", 2520.0))


class RuleTests(ErpCase):
    def test_over_receive_needs_confirm(self):
        with self.assertRaises(er.OverReceiveWarning) as cm:
            er.create_receive(self.req([{"po_no": "PO-2", "row_no": 1, "qty": 15}]), "t", "")
        self.assertEqual(cm.exception.items[0]["over"], 5.0)
        self.assertFalse(self.erp.inserted("ordExamineMain") or self.erp.committed)
        self.assertEqual(er.list_history(), [])  # 警告不是錯誤，不記失敗
        pv = er.preview_receive(self.req([{"po_no": "PO-2", "row_no": 1, "qty": 15}]))
        self.assertTrue(pv["needs_confirm"])
        r = er.create_receive(self.req([{"po_no": "PO-2", "row_no": 1, "qty": 15}], confirm=True), "t", "")
        self.assertTrue(r["ok"])
        sub = next(x for x in self.rows("ordBillSub") if x["BillNO"] == "PO-2")
        self.assertEqual(sub["QtyRemain"], 0)  # 不會變負
        self.assertEqual(next(x for x in self.rows("ordBillMain") if x["BillNO"] == "PO-2")["BillStatus"], 1)

    def test_vendor_lock(self):
        with self.assertRaisesRegex(er.ReceiveValidationError, "同一家廠商"):
            er.preview_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 1}, {"po_no": "PO-X", "row_no": 1, "qty": 1}]))
        self.assertFalse(self.erp.inserted("ordExamineMain"))

    def test_currency_mismatch(self):
        self.rows("ordBillMain")[1]["CurrID"] = "USD"
        with self.assertRaisesRegex(er.ReceiveValidationError, "幣別"):
            er.preview_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 1}, {"po_no": "PO-2", "row_no": 1, "qty": 1}]))

    def test_bad_inputs(self):
        for lines, msg in (
            ([{"po_no": "PO-NONE", "row_no": 1, "qty": 1}], "找不到採購單"),
            ([{"po_no": "PO-1", "row_no": 9, "qty": 1}], "沒有第 9 列"),
            ([{"po_no": "PO-CLOSED", "row_no": 1, "qty": 1}], "已結案"),
            ([{"po_no": "PO-1", "row_no": 1, "qty": 0}], "大於 0"),
            ([{"po_no": "PO-1", "row_no": 1, "qty": 1}, {"po_no": "PO-1", "row_no": 1, "qty": 2}], "重複"),
            ([], "1～"),
        ):
            with self.assertRaisesRegex(er.ReceiveValidationError, msg):
                er.preview_receive({"lines": lines})

    def test_missing_trade_or_warehouse(self):
        self.erp.tables["comCustTrade"] = []
        with self.assertRaisesRegex(er.ReceiveValidationError, "comCustTrade"):
            er.preview_receive(self.req())
        self.erp.tables["comCustTrade"] = [{"Flag": 2, "ID": "CS007", "DayOfClose": 31, "InvoiceStyle": 1}]
        self.erp.tables["comWareHouse"] = []
        with self.assertRaisesRegex(er.ReceiveValidationError, "倉庫"):
            er.preview_receive(self.req())

    def test_warehouse_env(self):
        self.erp.tables["comWareHouse"].append({"WareHouseID": "05"})
        with patch.dict(os.environ, {"ERP_RECEIVE_WAREHOUSE": "05"}):
            er.create_receive(self.req(), "t", "")
        self.assertEqual(self.rows("comProdRec")[0]["WareID"], "05")

    def test_guard_refuses_production_and_non_test(self):
        for target in ("CHIComp03", "CHIComp07", "CHIComp99"):
            with self.assertRaises(er.ReceiveValidationError):
                er.preview_receive(self.req(target=target))
            with self.assertRaises(er.ReceiveValidationError):
                er.create_receive(self.req(target=target), "t", "")
        with patch.dict(os.environ, {"ERP_WRITE_TARGET": "CHIComp03"}):
            with self.assertRaises(er.ReceiveValidationError):
                er.create_receive(self.req(), "t", "")
            self.assertFalse(er.get_config()["available"])
        with patch.dict(os.environ, {"ERP_TEST_TARGETS": "CHIComp03,CHIComp13"}):
            with self.assertRaises(er.ReceiveValidationError):
                er.create_receive(self.req(target="CHIComp03"), "t", "")
        self.assertEqual(self.erp.executed, [])

    def test_db_name_mismatch_aborts(self):
        self.erp.db_name = "CHIComp03"
        with self.assertRaisesRegex(ep.PoValidationError, "不符"):
            er.create_receive(self.req(), "t", "")
        self.assertFalse(self.erp.inserted("ordExamineMain"))

    def test_rollback_on_midway_failure_hides_secrets(self):
        self.erp.fail_on = "UPDATE dbo.comProduct"
        before = copy.deepcopy(self.erp.tables)
        with self.assertRaises(ep.ErpUnavailable) as cm:
            er.create_receive(self.req(), "t", "")
        self.assertNotIn("secret-pw", str(cm.exception))
        self.assertTrue(self.erp.rolled_back and not self.erp.committed)
        self.assertEqual(self.erp.tables, before)
        h = er.list_history()
        self.assertEqual((h[0]["status"], h[0]["rm_no"]), ("error", ""))
        self.assertNotIn("secret-pw", h[0]["error"])

    def test_schema_mismatch_aborts_without_commit(self):
        orig = ep.table_columns

        def cols(cur, table):
            c = orig(cur, table)
            return c + [{"name": "NewCol", "identity": False, "computed": False}] if table == "stkBillSub" else c

        with patch.object(ep, "table_columns", cols):
            with self.assertRaises(ep.ErpError):
                er.create_receive(self.req(), "t", "")
        self.assertFalse(self.erp.committed)
        self.assertTrue(self.erp.rolled_back)

    def test_verify_mismatch_rolls_back(self):
        with patch.object(er, "_verify", side_effect=ep.PoSchemaError("讀回不符")):
            with self.assertRaises(ep.PoSchemaError):
                er.create_receive(self.req(), "t", "")
        self.assertTrue(self.erp.rolled_back and not self.erp.committed)

    def test_duplicate_submit_protection(self):
        er.create_receive(self.req(client_token="abc"), "t", "")
        with self.assertRaises(ep.DuplicateSubmitError):
            er.create_receive(self.req(client_token="abc"), "t", "")
        with self.assertRaises(ep.DuplicateSubmitError):  # 無 token 但內容相同、60 秒內
            er.create_receive(self.req(), "t", "")

    def lose_response(self, *, committed, **kw):
        """模擬 commit 途中斷線：committed 決定正航實際有沒有留下資料。"""
        def commit(conn):
            if committed:
                self.erp._snapshot = copy.deepcopy(self.erp.tables)
            raise RuntimeError("connection lost")

        with patch.object(FakeConn, "commit", commit), self.assertRaisesRegex(er.ErpUnavailable, "結果不確定"):
            er.create_receive(self.req(client_token="abc", **kw), "t", "")

    def statuses(self):
        return [r["status"] for r in self.conn.execute("SELECT status FROM erp_receipts ORDER BY id")]

    def test_check_reports_result_by_token(self):
        self.assertEqual(er.check_receive(self.req(client_token="abc")), {"status": "not_written", "error": ""})
        made = er.create_receive(self.req(client_token="abc"), "t", "")
        r = er.check_receive(self.req(client_token="abc"))
        self.assertEqual((r["status"], r["rm_no"], r["receipt_id"], r["total"]),
                         ("written", made["rm_no"], made["receipt_id"], 2520.0))
        with self.assertRaises(er.ReceiveValidationError):
            er.check_receive(self.req())

    def test_lost_commit_response_is_found_even_on_a_later_day(self):
        self.lose_response(committed=True)
        self.assertEqual(self.statuses(), ["pending"])
        with patch.object(er, "local_now", lambda: NOW + timedelta(days=3)):
            r = er.check_receive(self.req(client_token="abc"))
        self.assertEqual((r["status"], r["rm_no"]), ("written", "RM-20261030002"))
        self.assertEqual(self.statuses(), ["ok"])

    def test_lost_commit_that_rolled_back_can_be_sent_again(self):
        self.lose_response(committed=False)
        self.assertEqual(er.check_receive(self.req(client_token="abc"))["status"], "not_written")
        made = er.create_receive(self.req(client_token="abc"), "t", "")
        self.assertEqual(er.check_receive(self.req(client_token="abc"))["rm_no"], made["rm_no"])
        self.assertEqual(self.statuses(), ["error", "ok"])

    def test_number_reused_by_another_receipt_is_not_ours(self):
        self.lose_response(committed=False)
        self.conn.execute("UPDATE erp_receipts SET target_db='other'")  # 讓別張單先拿到同一組單號
        other = er.create_receive(self.req([{"po_no": "PO-2", "row_no": 1, "qty": 10}]), "t", "")
        self.conn.execute("UPDATE erp_receipts SET target_db='CHIComp13'")
        self.assertEqual(other["rm_no"], "RM-20261030002")
        self.assertEqual(er.check_receive(self.req(client_token="abc"))["status"], "not_written")

    def test_edited_quantity_in_erp_still_counts_as_written(self):
        self.lose_response(committed=True)
        for row in self.rows("ordExamineSub"):
            row["Quantity"] = Decimal(90)
        self.assertEqual(er.check_receive(self.req(client_token="abc"))["status"], "written")

    def test_rm_number_taken_by_manual_bill_is_not_ours(self):
        self.lose_response(committed=False)
        self.erp.table("comProdRec").append({"Flag": 100, "BillNO": "RM-20261030002", "FromNO": ""})
        self.rows("stkBillMain").append({"Flag": 100, "BillNO": "RM-20261030002"})
        self.assertEqual(er.check_receive(self.req(client_token="abc"))["status"], "not_written")

    def test_receipt_whose_receiving_note_was_deleted_is_still_ours(self):
        self.lose_response(committed=True)
        self.erp.tables["ordExamineSub"] = [r for r in self.rows("ordExamineSub") if r["Flag"] != 5]
        self.assertEqual(er.check_receive(self.req(client_token="abc"))["status"], "written")

    def test_repeat_of_a_recent_line_needs_confirmation(self):
        again = self.req([{"po_no": "PO-1", "row_no": 1, "qty": 40}], client_token="new")
        self.lose_response(committed=True)
        for _ in range(2):  # 查清之後（pending 已變 ok）再送一樣要問
            with self.assertRaises(er.RepeatReceiveWarning) as caught:
                er.create_receive(again, "t", "")
            self.assertEqual([(i["rm_no"], i["qty"]) for i in caught.exception.items], [("RM-20261030002", 100.0)])
        self.assertEqual((len(self.rows("stkBillMain")), self.statuses()), (2, ["ok"]))
        # 確認要再收，仍然會問超收
        with self.assertRaises(er.OverReceiveWarning):
            er.create_receive({**again, "confirm_repeat": True}, "t", "")
        self.assertTrue(er.create_receive({**again, "confirm_repeat": True, "confirm": True}, "t", "")["ok"])

    def test_repeat_warning_is_limited_to_same_line_and_recent_days(self):
        er.create_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 10}]), "t", "")
        self.assertTrue(er.create_receive(self.req([{"po_no": "PO-1", "row_no": 2, "qty": 10}]), "t", "")["ok"])
        self.conn.execute("UPDATE erp_receipts SET created_at='2026-10-27T09:59:00'")
        self.assertTrue(er.create_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 20}]), "t", "")["ok"])

    def test_nothing_is_written_while_a_lost_receive_cannot_be_checked(self):
        self.lose_response(committed=True)
        self.erp.fail_on = "FROM ordExamineSub"
        with self.assertRaises(er.ErpUnavailable):
            er.check_receive(self.req(client_token="abc"))
        with self.assertRaises(er.ErpUnavailable):
            er.create_receive(self.req([{"po_no": "PO-2", "row_no": 1, "qty": 1}]), "t", "")
        self.assertEqual(self.statuses(), ["pending"])

    def test_local_log_failures_never_hide_the_erp_result(self):
        locked = sqlite3.OperationalError("database is locked")
        with patch.object(db, "finish_erp_receipt", side_effect=locked), patch.object(db, "log_activity", side_effect=locked):
            made = er.create_receive(self.req(client_token="abc"), "t", "")
        self.assertTrue(made["ok"])
        self.assertEqual(er.check_receive(self.req(client_token="abc"))["rm_no"], made["rm_no"])
        # 待確認紀錄存不進去就不 commit
        self.erp.committed = False
        with patch.object(db, "add_erp_receipt", side_effect=locked), patch.object(db, "log_activity", side_effect=locked), \
                self.assertRaisesRegex(er.ErpUnavailable, "已 rollback"):
            er.create_receive(self.req([{"po_no": "PO-2", "row_no": 1, "qty": 1}]), "t", "")
        self.assertFalse(self.erp.committed)

    def test_check_running_while_same_receive_in_progress(self):
        seen = []
        real = er._write

        def write(*args):
            seen.append(er.check_receive(self.req(client_token="abc")))
            return real(*args)

        with patch.object(er, "_write", write):
            er.create_receive(self.req(client_token="abc"), "t", "")
        self.assertEqual(seen, [{"status": "running"}])

    def test_schema_overrides_use_real_columns(self):
        with self.assertRaises(ep.PoSchemaError):
            er._row("stkBillSub", NoSuchColumn=1)

    def test_open_lines_filters(self):
        r = er.list_open_lines()
        self.assertEqual([(l["po_no"], l["row_no"]) for l in r["lines"]], [("PO-1", 1), ("PO-1", 2), ("PO-2", 1), ("PO-X", 1)])
        self.assertEqual(r["lines"][0]["vendor_name"], "甲")
        self.assertIn("m.BillStatus = 0", self.erp.executed[-1][0])
        er.list_open_lines(vendor="CS007", q="a_b")
        sql, params = self.erp.executed[-1]
        self.assertIn("m.CustomerID = %s", sql)
        self.assertIn("%a[_]b%", params)

    def test_open_lines_keeps_newest_and_sorts_ascending(self):
        # 舊單很多的廠商：TOP 要取最新的明細，回傳仍依日期 / 單號 / 項次升冪
        data = [("PO-2006", 1, 20060105), ("PO-2016", 1, 20160301), ("PO-2026A", 2, 20260110),
                ("PO-2026A", 1, 20260110), ("PO-2026B", 1, 20261120)]
        executed = []

        class Cur:
            def execute(self, sql, params=()):
                executed.append(sql)
                if "FROM ordBillSub" not in sql:
                    self.rows = [("CHIComp03",)]
                    return
                top = int(re.search(r"TOP (\d+)", sql).group(1))
                rows = sorted(data, key=lambda r: r[1])
                rows = sorted(rows, key=lambda r: (r[2], r[0]), reverse="BillDate DESC, m.BillNO DESC" in sql)
                self.rows = [(no, rn, bd, "P0175", "廠", "", "X", "", 1, 1, 1, 0.05, "", "NTD", 1)
                             for no, rn, bd in rows][:top]

            def fetchone(self):
                return self.rows[0] if self.rows else None

            def fetchall(self):
                return list(self.rows)

        class Conn:
            def cursor(self):
                return Cur()

            def rollback(self):
                pass

            def close(self):
                pass

        with patch.object(ep, "_connect_write", lambda creds: Conn()), patch.object(ep, "_check_db_name", lambda cur, t: None):
            r = er.list_open_lines(vendor="P0175", limit=3)
        self.assertIn("ORDER BY m.BillDate DESC, m.BillNO DESC, s.RowNO", executed[-1])
        self.assertTrue(r["truncated"])
        self.assertEqual([(l["po_no"], l["row_no"]) for l in r["lines"]],
                         [("PO-2026A", 1), ("PO-2026A", 2), ("PO-2026B", 1)])


class ApiTests(ErpCase):
    def setUp(self):
        super().setUp()
        os.environ.setdefault("PYTEST_CURRENT_TEST", "1")
        from main import app
        self.client = TestClient(app)

    def test_endpoints(self):
        cfg = self.client.get("/api/erp-receive/config").json()
        self.assertTrue(cfg["available"] and cfg["is_test"] and cfg["warehouse"] == "001")
        self.assertNotIn("secret-pw", str(cfg))
        self.assertEqual(len(self.client.get("/api/erp-receive/open-lines").json()["lines"]), 4)
        body = {"lines": [{"po_no": "PO-1", "row_no": 1, "qty": 100}]}
        pv = self.client.post("/api/erp-receive/preview", json=body)
        self.assertEqual(pv.status_code, 200, pv.text)
        ok = self.client.post("/api/erp-receive/create", json={**body, "client_token": "t1"})
        self.assertEqual(ok.status_code, 200, ok.text)
        self.assertEqual(ok.json()["rm_no"], "RM-20261030002")
        self.assertEqual(self.client.get("/api/erp-receive/history").json()["receipts"][0]["rm_no"], "RM-20261030002")
        checked = self.client.post("/api/erp-receive/check", json={**body, "client_token": "t1"})
        self.assertEqual((checked.status_code, checked.json()["status"]), (200, "written"))
        dup = self.client.post("/api/erp-receive/create", json={**body, "client_token": "t1"})
        self.assertEqual(dup.status_code, 409)

    def test_over_receive_and_errors(self):
        body = {"lines": [{"po_no": "PO-2", "row_no": 1, "qty": 99}]}
        r = self.client.post("/api/erp-receive/create", json=body)
        self.assertEqual(r.status_code, 200)
        self.assertEqual((r.json()["ok"], r.json()["over_receive_warning"][0]["over"]), (False, 89.0))
        self.assertEqual(self.client.post("/api/erp-receive/create", json={**body, "confirm": True}).status_code, 200)
        self.assertEqual(self.client.post("/api/erp-receive/preview", json={"lines": []}).status_code, 400)
        self.assertEqual(self.client.post("/api/erp-receive/preview", json={"target": "CHIComp03", "lines": body["lines"]}).status_code, 400)
        self.erp.fail_on = "UPDATE dbo.comProduct"
        fail = self.client.post("/api/erp-receive/create", json={"lines": [{"po_no": "PO-1", "row_no": 1, "qty": 1}]})
        self.assertEqual(fail.status_code, 503)
        self.assertNotIn("secret-pw", fail.text)

    def test_edit_auth_protects_post_not_get(self):
        from starlette.requests import Request
        from app.services.edit_auth import request_requires_edit_auth

        def req(method, path):
            return Request({"type": "http", "method": method, "path": path, "headers": [], "query_string": b""})
        self.assertTrue(request_requires_edit_auth(req("POST", "/api/erp-receive/preview")))
        self.assertTrue(request_requires_edit_auth(req("POST", "/api/erp-receive/create")))
        self.assertFalse(request_requires_edit_auth(req("GET", "/api/erp-receive/open-lines")))


class StaticTests(unittest.TestCase):
    root = Path(__file__).resolve().parent.parent / "static"

    def test_picker_and_tab_present(self):
        picker = (self.root / "modules" / "open_line_picker.js").read_text(encoding="utf-8")
        self.assertIn("export function createOpenLinePicker", picker)
        self.assertNotIn("erp-receive", picker)
        recv = (self.root / "modules" / "erp_receive.js").read_text(encoding="utf-8")
        self.assertIn("/api/erp-receive/create", recv)
        self.assertIn("open_line_picker.js", recv)
        html = (self.root / "index.html").read_text(encoding="utf-8")
        self.assertIn('data-tab="erp-receive-tab"', html)
        self.assertIn('id="tab-erp-receive-tab"', html)
        self.assertIn("erp_receive.js", html)
        self.assertIn("一次收料", html)


# ── 成本 / 日期（照正航 comParams）────────────────────────────────────────────

class CostTests(ErpCase):
    def setup_params(self, by_ware, digits, dot):
        self.erp.tables["comParams"] = params(by_ware, digits, dot)

    def product(self, prod):
        return next(x for x in self.rows("comProduct") if x["ProdID"] == prod)

    def ware(self, prod, ware="001"):
        return next((x for x in self.rows("comWareAmount") if x["ProdID"] == prod and x["WareID"] == ware), None)

    def rec(self, prod):
        return next(x for x in self.rows("comProdRec") if x["ProdID"] == prod)

    def stock_company(self, prod, ctotal, avg, wares):
        """設定一個料號的全公司成本資料：wares = {WareID: Quantity}"""
        self.erp.tables["comProduct"] = [{"ProdID": prod, "CTotalCost": Decimal(ctotal), "CAvgCost": avg,
                                          "LatestPurchDate": 0, "LatestIndate": 11111111}]
        self.erp.tables["comWareAmount"] = [{"ProdID": prod, "WareID": w, "Quantity": Decimal(q), "TotalCost": Decimal(0),
                                             "Cost": Decimal(7), "BCQty": Decimal(q), "LatestPurchDate": 0, "LatestInDate": 22222222}
                                            for w, q in wares.items()]
        self.erp.tables["comWareHouse"] = [{"WareHouseID": w} for w in set(wares) | {"001"}]
        self.erp.tables["ordBillSub"] = [po_sub("PO-1", 1, prod, 100000, price=1)]
        self.erp.tables["StkYearMonthQty"] = []

    def receive(self, prod, qty, price):
        self.erp.tables["ordBillSub"] = [po_sub("PO-1", 1, prod, 10 ** 7, price=price)]
        return er.create_receive({"lines": [{"po_no": "PO-1", "row_no": 1, "qty": qty}], "confirm": True, "confirm_repeat": True}, "t", "")

    def comp03_case(self, prod, old_q, old_ct, qty, price, expect_avg, other_wares=None):
        self.setup_params(0, 3, 1)
        wares = {"001": old_q}
        wares.update(other_wares or {})
        self.stock_company(prod, old_ct, 0.0, wares)
        self.receive(prod, qty, price)
        self.assertEqual(self.product(prod)["CAvgCost"], expect_avg)
        self.assertEqual(self.rec(prod)["CostAvg"], expect_avg)

    # Comp03 實際資料四個例子（CostByWare=0, 3 位）
    def test_comp03_examples(self):
        self.comp03_case("EC-30026A", 365, 33521, 1500, 26, 38.885)
        self.comp03_case("OC-10962B", 375, 2626, 1200, 5, 5.477)
        self.comp03_case("UC-M0005A", 487, 303387, 648, Decimal("405833") / 648, 624.863)
        self.comp03_case("OC-10803B", 0, 0, 22000, Decimal("10300") / 22000, 0.468)

    def test_company_wide_uses_all_warehouses_and_leaves_ware_cost(self):
        self.setup_params(0, 3, 1)
        self.stock_company("AC-1", 33521, 91.838, {"001": 100, "002": 265})
        self.receive("AC-1", 1500, 26)
        self.assertEqual(self.product("AC-1")["CAvgCost"], 38.885)  # 72521 / 1865
        self.assertEqual(self.product("AC-1")["CTotalCost"], Decimal(72521))
        w = self.ware("AC-1")
        self.assertEqual((w["Quantity"], w["TotalCost"], w["Cost"]), (Decimal(1600), Decimal(39000), Decimal(7)))  # Cost 不維護
        self.assertEqual(self.ware("AC-1", "002")["Quantity"], Decimal(265))
        # 當月第一筆：AtLastQuan = 所有倉庫合計 365 + 1500
        self.assertEqual({(x["WareID"], x["AtLastQuan"]) for x in self.rows("stkYearMonthAvg")}, {("", Decimal(1865))})
        self.assertEqual(self.rows("StkYearMonthQty")[0]["WareID"], "001")  # 月庫存仍依倉庫

    def test_company_wide_month_avg_insert_uses_total_stock(self):
        # SP-10019B / RM-20261111002：當月沒有列、001 倉 0 + 015 倉 189，進 300 → AtLastQuan 489（不是 300）
        self.setup_params(0, 3, 1)
        self.stock_company("SP-10019B", 0, 0.0, {"001": 0, "015": 189})
        self.receive("SP-10019B", 300, 1)
        avg = self.rows("stkYearMonthAvg")
        self.assertEqual([(x["ProdID"], x["WareID"], x["BatchID"], x["AtLastQuan"]) for x in avg],
                         [("SP-10019B", "", "", Decimal(489))])
        self.assertEqual([(x["WareID"], x["Quantity"]) for x in self.rows("StkYearMonthQty")], [("001", Decimal(300))])

    def test_company_wide_month_avg_existing_row_update_unchanged(self):
        self.setup_params(0, 3, 1)
        self.stock_company("SP-10019B", 0, 0.0, {"001": 0, "015": 189})
        self.erp.tables["stkYearMonthAvg"] = [{"YearMonth": 202610, "ProdID": "SP-10019B", "WareID": "", "BatchID": "",
                                               "AtLastQuan": Decimal(189)}]
        self.erp.tables["StkYearMonthQty"] = [{"YearMonth": 202610, "ProdID": "SP-10019B", "WareID": "001",
                                               "Quantity": Decimal(7)}]
        self.receive("SP-10019B", 300, 1)
        self.assertEqual([x["AtLastQuan"] for x in self.rows("stkYearMonthAvg")], [Decimal(489)])  # 189 + 300
        self.assertEqual([x["Quantity"] for x in self.rows("StkYearMonthQty")], [Decimal(307)])  # 7 + 300

    def test_company_wide_new_ware_row_cost_zero_and_avg_row_accumulates(self):
        self.setup_params(0, 3, 1)
        self.stock_company("AC-1", 0, 0.0, {})
        self.erp.tables["stkYearMonthAvg"] = [{"YearMonth": 202610, "ProdID": "AC-1", "WareID": "", "BatchID": "",
                                               "AtLastQuan": Decimal(5)}]
        self.receive("AC-1", 10, 3)
        self.assertEqual(self.ware("AC-1")["Cost"], 0)
        self.assertEqual(self.rows("stkYearMonthAvg")[0]["AtLastQuan"], Decimal(15))
        self.assertEqual(self.product("AC-1")["CAvgCost"], 3.0)

    def test_company_wide_nonpositive_qty_keeps_avg_and_warns(self):
        self.setup_params(0, 3, 1)
        self.stock_company("AC-1", 500, 12.5, {"001": -50})
        r = self.receive("AC-1", 30, 2)  # -50 + 30 = -20
        self.assertEqual(self.product("AC-1")["CAvgCost"], 12.5)
        self.assertEqual(self.product("AC-1")["CTotalCost"], Decimal(560))
        self.assertEqual(self.rec("AC-1")["CostAvg"], 12.5)
        self.assertTrue(any(w["code"] == "cost_nonpositive_qty" for w in r["warnings"]))
        self.stock_company("AC-1", 500, 12.5, {"001": -31})
        r = self.receive("AC-1", 31, 2)  # 剛好 0
        self.assertEqual(self.product("AC-1")["CAvgCost"], 12.5)
        self.assertTrue(any(w["code"] == "cost_nonpositive_qty" for w in r["warnings"]))

    def test_company_wide_multiple_lines_same_product_aggregated(self):
        self.setup_params(0, 3, 1)
        self.stock_company("AC-1", 1000, 10.0, {"001": 100})
        self.erp.tables["ordBillSub"] = [po_sub("PO-1", 1, "AC-1", 1000, price=20), po_sub("PO-1", 2, "AC-1", 1000, price=30)]
        er.create_receive({"lines": [{"po_no": "PO-1", "row_no": 1, "qty": 10}, {"po_no": "PO-1", "row_no": 2, "qty": 20}]}, "t", "")
        # (1000 + 200 + 600) / (100 + 30) = 13.846...
        self.assertEqual(self.product("AC-1")["CAvgCost"], 13.846)
        self.assertEqual([x["CostAvg"] for x in self.rows("comProdRec")], [13.846, 13.846])
        self.assertEqual(len([u for u in self.erp.executed if u[0].startswith("UPDATE dbo.comProduct")]), 1)
        # 月平均表只新增一次，AtLastQuan = 100 + 10 + 20；月庫存 = 本單淨異動 30
        self.assertEqual([x["AtLastQuan"] for x in self.rows("stkYearMonthAvg")], [Decimal(130)])
        self.assertEqual([x["Quantity"] for x in self.rows("StkYearMonthQty")], [Decimal(30)])

    def test_per_ware_cost_and_company_avg_untouched(self):
        self.setup_params(1, 5, 0)
        self.erp.tables["comProduct"] = [{"ProdID": "AC-2", "CTotalCost": Decimal(5447), "CAvgCost": 23.996,
                                          "LatestPurchDate": 0, "LatestIndate": 1}]
        r = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 2, "qty": 20}]), "t", "")  # AC-2: 10/100 + 20×24
        self.assertEqual(self.product("AC-2")["CAvgCost"], 23.996)
        self.assertEqual(self.product("AC-2")["CTotalCost"], Decimal(5927))
        self.assertEqual(self.ware("AC-2")["Cost"], 580 / 30)
        self.assertEqual(self.rec("AC-2")["CostAvg"], 580 / 30)
        self.assertEqual({(x["WareID"], x["AtLastQuan"]) for x in self.rows("stkYearMonthAvg")}, {("001", Decimal(30))})
        self.assertEqual(r["cost_params"], {"cost_by_ware": True, "digits": 5, "dot": False})

    def test_per_ware_new_row_and_rounding(self):
        self.setup_params(1, 3, 1)
        self.receive_new = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 3, "price": "10.0005"}]), "t", "")
        # 金額 round(3 × 10.0005) = 30 → 30/3 = 10
        self.assertEqual(self.ware("AC-1")["Cost"], 10.0)
        self.setup_params(1, 3, 1)
        self.erp.tables["comWareAmount"] = [{"ProdID": "AC-2", "WareID": "001", "Quantity": Decimal(10), "TotalCost": Decimal(100),
                                             "Cost": Decimal(10), "BCQty": Decimal(10)}]
        er.create_receive(self.req([{"po_no": "PO-1", "row_no": 2, "qty": 3, "price": 1}]), "t", "")  # 103 / 13 = 7.923076…
        self.assertEqual(self.ware("AC-2")["Cost"], 7.923)

    def test_rounding_half_up_vs_unrounded(self):
        params3 = {"cost_by_ware": False, "digits": 3, "dot": True}
        self.assertEqual(er._round_cost(Decimal("0.0005"), params3), 0.001)
        self.assertEqual(er._round_cost(Decimal("2.6665"), params3), 2.667)
        self.assertEqual(er._round_cost(Decimal("2.6664"), params3), 2.666)
        raw = {"cost_by_ware": True, "digits": 5, "dot": False}
        self.assertEqual(er._round_cost(Decimal(26113) / Decimal(407), raw), 26113 / 407)
        self.assertEqual(er._round_cost(Decimal(128048) / Decimal(492), raw), 128048 / 492)

    def test_per_ware_nonpositive_qty_keeps_cost_and_warns(self):
        self.setup_params(1, 5, 0)
        self.erp.tables["comWareAmount"] = [{"ProdID": "AC-2", "WareID": "001", "Quantity": Decimal(-50), "TotalCost": Decimal(-500),
                                             "Cost": Decimal(10), "BCQty": Decimal(0)}]
        r = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 2, "qty": 20}]), "t", "")
        self.assertEqual(self.ware("AC-2")["Cost"], Decimal(10))
        self.assertEqual(self.rec("AC-2")["CostAvg"], 10.0)
        self.assertTrue(any(w["code"] == "cost_nonpositive_qty" for w in r["warnings"]))

    def test_latest_indate_never_updated(self):
        for by_ware in (0, 1):
            self.erp = make_erp()
            self.setup_params(by_ware, 3, 1)
            self.stock_company("AC-1", 100, 1.0, {"001": 10})
            with patch.object(ep, "_connect_write", lambda creds: self.erp.connect()):
                self.receive("AC-1", 5 + by_ware, 2)
            self.assertNotIn("latestindate", " ".join(s for s, _ in self.erp.executed if s.startswith("UPDATE")).lower())
            self.assertEqual(self.product("AC-1")["LatestIndate"], 11111111)
            self.assertEqual(self.ware("AC-1")["LatestInDate"], 22222222)
            self.assertEqual((self.product("AC-1")["LatestPurchDate"], self.ware("AC-1")["LatestPurchDate"]), (20261030, 20261030))

    def test_missing_or_bad_params_refused(self):
        for name in ("CostByWare", "ComCostDigs", "comCostDot"):
            self.erp.tables["comParams"] = [x for x in params(1, 5, 0) if x["ParamName"] != name]
            with self.assertRaisesRegex(er.ReceiveValidationError, f"找不到正航成本參數.*{name}"):
                er.preview_receive(self.req())
            with self.assertRaises(er.ReceiveValidationError):
                er.create_receive(self.req(), "t", "")
            self.assertFalse(self.erp.inserted("ordExamineMain"))
        self.erp.tables["comParams"] = [x for x in params(1, 5, 0)] + []
        self.erp.tables["comParams"][0]["paramValue"] = "2"
        with self.assertRaises(er.ReceiveValidationError):
            er.preview_receive(self.req())

    def test_user_specific_params_ignored(self):
        self.erp.tables["comParams"] = params(1, 5, 0) + [{"UserID": "andy", "ParamName": "CostByWare", "paramValue": "0"}]
        self.assertTrue(er.preview_receive(self.req())["cost_params"]["cost_by_ware"])


# ── 進貨單表頭照公司設定（v2026.10.30.10）──────────────────────────────────────

class BillParamTests(ErpCase):
    def stk(self, n):
        return next(x for x in self.rows("stkBillMain") if x["BillNO"] == n)

    def test_load_bill_params_by_company(self):
        cur = FakeCursor(self.erp)
        self.assertEqual(er.load_bill_params(cur, "CHIComp13"),
                         {"detail": "A", "bill_status": 1, "bill_status_source": "company", "create_acc_by_fund": ""})
        self.erp.tables["comParams"] = params(0, 3, 1, describe="") + [
            {"UserID": "", "ParamName": "CreateAccByFund", "paramValue": "1"}]
        self.assertEqual(er.load_bill_params(cur, "CHIComp03"),
                         {"detail": "", "bill_status": 0, "bill_status_source": "company", "create_acc_by_fund": "1"})
        # 沒列在 RM_BILL_STATUS_AT_CREATION 的公司：依 CreateAccByFund
        self.assertEqual(er.load_bill_params(cur, "CHIComp07")["bill_status"], 0)
        self.erp.tables["comParams"] = params(0, 3, 1)
        p = er.load_bill_params(cur, "CHIComp07")
        self.assertEqual((p["bill_status"], p["bill_status_source"], p["detail"]), (1, "CreateAccByFund", "A"))
        # 使用者層級的參數不算
        self.erp.tables["comParams"] = [x for x in params(0, 3, 1) if x["ParamName"] != "ComDefDescribe"] + [
            {"UserID": "andy", "ParamName": "ComDefDescribe", "paramValue": "Z"}]
        self.assertEqual(er.load_bill_params(cur, "CHIComp13")["detail"], "")

    def test_comp13_header_detail_a_status_1(self):
        r = er.create_receive(self.req(), "t", "")
        self.assertEqual((self.stk(r["rm_no"])["Detail"], self.stk(r["rm_no"])["BillStatus"]), ("A", 1))
        self.assertEqual(r["bill_params"]["bill_status"], 1)

    def test_comp03_style_header_and_po_close_unaffected(self):
        self.erp.tables["comParams"] = params(1, 5, 0, describe="") + [
            {"UserID": "", "ParamName": "CreateAccByFund", "paramValue": "1"}]
        with patch.dict(er.RM_BILL_STATUS_AT_CREATION, {"CHIComp13": 0}):
            r = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 100},
                                            {"po_no": "PO-1", "row_no": 2, "qty": 50}]), "t", "")
        stk = self.stk(r["rm_no"])
        self.assertEqual((stk["Detail"], stk["BillStatus"], stk["NotPayed"], stk["InCost"], stk["ShareType"]), ("", 0, 0, 0, 0))
        main = next(x for x in self.rows("ordBillMain") if x["BillNO"] == "PO-1")
        self.assertEqual((main["BillStatus"], main["EndacaseDate"]), (1, 20261030))  # 採購單結案照舊

    def test_fax_from_po(self):
        self.rows("ordBillMain")[0]["FaxNo"] = "06-2535027"
        r = er.create_receive(self.req(), "t", "")
        acc = next(x for x in self.rows("comBillAccounts") if x["FundBillNo"] == r["rm_no"])
        self.assertEqual(acc["FaxNo"], "06-2535027")


# ── v2026.10.30.11：正式公司 CHIComp03 開關、ERP_RECEIVE_TARGET、更新平均成本開關 ───────────

PROD_ON = {"ERP_RECEIVE_TARGET": "CHIComp03", "ERP_ALLOW_PROD_WRITE_CHICOMP03": "1",
           "ERP_SQL_WRITE_USER_CHICOMP03": "w03", "ERP_SQL_WRITE_PASSWORD_CHICOMP03": "prod-secret",
           "ERP_SQL_WRITE_SERVER_CHICOMP03": "10.0.0.3,1433"}


class ProductionTargetTests(ErpCase):
    def prod_env(self, **overrides):
        env = {**PROD_ON, **overrides}
        for k in [k for k, v in env.items() if v is None]:
            env.pop(k)
            os.environ.pop(k, None)
        return patch.dict(os.environ, env)

    def test_prod_write_allowed_with_flag_target_and_creds(self):
        self.erp.db_name = "CHIComp03"
        self.erp.tables["comParams"] = params(0, 3, 1, describe="")
        with self.prod_env():
            cfg = er.get_config()
            self.assertEqual((cfg["target"], cfg["label"], cfg["is_production"], cfg["available"]),
                             ("CHIComp03", "公司3（正式）", True, True))
            self.assertNotIn("prod-secret", str(cfg))
            creds = ep.write_credentials("CHIComp03")
            self.assertEqual((creds["user"], creds["server"], creds["port"], creds["database"]),
                             ("w03", "10.0.0.3", 1433, "CHIComp03"))
            pv = er.preview_receive(self.req())
            self.assertEqual((pv["target"], pv["target_label"], pv["is_production"]), ("CHIComp03", "公司3（正式）", True))
            r = er.create_receive(self.req(), "t", "")
            self.assertEqual(r["target"], "CHIComp03")
            stk = next(x for x in self.rows("stkBillMain") if x["BillNO"] == r["rm_no"])
            self.assertEqual((stk["BillStatus"], stk["Detail"]), (0, ""))  # Comp03 既有規則不變
            self.assertTrue(r["rm_no"].startswith("RM-"))
            # 開採購單仍寫 ERP_WRITE_TARGET（CHIComp13）
            self.assertEqual(ep.get_target(), "CHIComp13")
            self.assertEqual(ep.get_config()["target"], "CHIComp13")

    def test_prod_refused_without_each_requirement(self):
        self.erp.db_name = "CHIComp03"
        cases = [
            {"ERP_ALLOW_PROD_WRITE_CHICOMP03": None},
            {"ERP_ALLOW_PROD_WRITE_CHICOMP03": "0"},
            {"ERP_ALLOW_PROD_WRITE_CHICOMP03": "true"},  # 只接受 '1'
            {"ERP_RECEIVE_TARGET": None},  # 只靠 ERP_WRITE_TARGET / 前端 target 不能開正式公司
        ]
        for case in cases:
            with self.subTest(case=case), self.prod_env(**case):
                with self.assertRaises(er.ReceiveValidationError):
                    er.create_receive(self.req(target="CHIComp03"), "t", "")
                with self.assertRaises(er.ReceiveValidationError):
                    er.preview_receive(self.req(target="CHIComp03"))
        with self.prod_env(ERP_RECEIVE_TARGET=None, ERP_WRITE_TARGET="CHIComp03"):
            self.assertFalse(er.get_config()["available"])
            with self.assertRaises(er.ReceiveValidationError):
                er.create_receive(self.req(), "t", "")
        # 沒有專用帳密：不可退回測試帳（ERP_SQL_TEST_*）
        with self.prod_env(ERP_SQL_WRITE_USER_CHICOMP03=None, ERP_SQL_WRITE_PASSWORD_CHICOMP03=None):
            self.assertFalse(er.get_config()["available"])
            with self.assertRaises(ep.ErpNotConfigured):
                er.create_receive(self.req(), "t", "")
        self.assertEqual(self.erp.executed, [])

    def test_receive_target_on_test_company_refuses_requested_prod(self):
        with patch.dict(os.environ, {**PROD_ON, "ERP_RECEIVE_TARGET": "CHIComp13"}):
            self.assertEqual(er.get_config()["target"], "CHIComp13")
            with self.assertRaises(er.ReceiveValidationError):
                er.create_receive(self.req(target="CHIComp03"), "t", "")
            r = er.create_receive(self.req(), "t", "")
            self.assertEqual(r["target"], "CHIComp13")
        with patch.dict(os.environ, {"ERP_RECEIVE_TARGET": "bad"}):
            self.assertIn("ERP_RECEIVE_TARGET", er.get_config()["reason"])

    def test_over_receive_2582_of_2500_allowed_on_prod(self):
        self.erp.db_name = "CHIComp03"
        self.erp.tables["comParams"] = params(0, 3, 1, describe="")
        self.erp.tables["ordBillSub"] = [po_sub("PO-2", 1, "AC-1", 2500)]
        line = [{"po_no": "PO-2", "row_no": 1, "qty": 2582}]
        with self.prod_env():
            pv = er.preview_receive(self.req(line))
            self.assertTrue(pv["needs_confirm"])
            self.assertTrue(any(w["code"] == "over_receive" for w in pv["warnings"]))
            with self.assertRaises(er.OverReceiveWarning) as cm:
                er.create_receive(self.req(line), "t", "")
            self.assertEqual(cm.exception.items[0]["over"], 82.0)
            r = er.create_receive(self.req(line, confirm=True), "t", "")
        self.assertTrue(r["ok"])
        self.assertEqual(r["totals"]["sum_qty"], 2582.0)
        sub = next(x for x in self.rows("ordBillSub") if x["BillNO"] == "PO-2")
        self.assertEqual(sub["QtyRemain"], 0)


class UpdateCostFlagTests(ErpCase):
    def product(self, prod):
        return next(x for x in self.rows("comProduct") if x["ProdID"] == prod)

    def ware(self, prod):
        return next(x for x in self.rows("comWareAmount") if x["ProdID"] == prod)

    def test_default_on_and_env_off(self):
        self.assertTrue(er.get_config()["update_cost_default"])
        self.assertTrue(er.normalize_request(self.req())["update_cost"])
        for v in ("0", "false", "off", "no"):
            with patch.dict(os.environ, {"ERP_RECEIVE_UPDATE_COST": v}):
                self.assertFalse(er.get_config()["update_cost_default"])
                self.assertFalse(er.normalize_request(self.req())["update_cost"])
                self.assertTrue(er.normalize_request(self.req(update_cost=True))["update_cost"])
        with patch.dict(os.environ, {"ERP_RECEIVE_UPDATE_COST": "1"}):
            self.assertFalse(er.normalize_request(self.req(update_cost=False))["update_cost"])

    def test_skip_cost_company_wide(self):
        # CostByWare = 0（Comp03 方式）：CAvgCost / CTotalCost 不動，LatestPurchDate 與庫存量照常
        self.erp.tables["comParams"] = params(0, 3, 1)
        self.erp.tables["comProduct"] = [{"ProdID": "AC-2", "CTotalCost": Decimal(100), "CAvgCost": 10.0, "LatestPurchDate": 0}]
        r = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 2, "qty": 50}], update_cost=False), "t", "")
        self.assertFalse(r["update_cost"])
        self.assertTrue(any(w["code"] == "cost_not_updated" for w in r["warnings"]))
        p = self.product("AC-2")
        self.assertEqual((p["CAvgCost"], p["CTotalCost"], p["LatestPurchDate"]), (10.0, Decimal(100), 20261030))
        w = self.ware("AC-2")
        self.assertEqual((w["Quantity"], w["TotalCost"], w["Cost"], w["LatestPurchDate"]),
                         (Decimal(60), Decimal(100), Decimal(10), 20261030))
        rec = next(x for x in self.rows("comProdRec") if x["BillNO"] == r["rm_no"])
        self.assertEqual(rec["CostAvg"], 10.0)  # 帶現有平均成本
        updates = " ".join(sql for sql, _ in self.erp.executed if sql.startswith("UPDATE dbo.comProduct")).lower()
        self.assertNotIn("cavgcost", updates)
        self.assertNotIn("ctotalcost", updates)
        self.assertIn("latestpurchdate", updates)

    def test_skip_cost_by_ware_and_new_ware_row(self):
        # CostByWare = 1（Comp13 方式）：倉庫 Cost / TotalCost 不動；新倉庫列 TotalCost = 0、Cost = 0
        r = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 100},
                                        {"po_no": "PO-1", "row_no": 2, "qty": 50}], update_cost=False), "t", "")
        w2 = self.ware("AC-2")
        self.assertEqual((w2["Quantity"], w2["TotalCost"], w2["Cost"]), (Decimal(60), Decimal(100), Decimal(10)))
        w1 = self.ware("AC-1")
        self.assertEqual((w1["Quantity"], w1["TotalCost"], w1["Cost"], w1["LatestPurchDate"]), (100, 0, 0, 20261030))
        p1 = self.product("AC-1")
        self.assertEqual((p1["CTotalCost"], p1["LatestPurchDate"]), (Decimal(5447), 20261030))
        recs = {x["ProdID"]: x["CostAvg"] for x in self.rows("comProdRec") if x["BillNO"] == r["rm_no"]}
        self.assertEqual(recs, {"AC-1": 0.0, "AC-2": 10.0})

    def test_cost_on_still_updates(self):
        r = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 2, "qty": 50}], update_cost=True), "t", "")
        self.assertTrue(r["update_cost"])
        self.assertEqual(self.ware("AC-2")["TotalCost"], Decimal(1300))
        self.assertEqual(self.product("AC-2")["CTotalCost"], Decimal(6647))

    def test_api_param(self):
        os.environ.setdefault("PYTEST_CURRENT_TEST", "1")
        from main import app
        client = TestClient(app)
        with patch.dict(os.environ, {"ERP_RECEIVE_UPDATE_COST": "0"}):
            self.assertFalse(client.get("/api/erp-receive/config").json()["update_cost_default"])
            body = {"lines": [{"po_no": "PO-1", "row_no": 2, "qty": 50}]}
            pv = client.post("/api/erp-receive/preview", json=body).json()
            self.assertFalse(pv["update_cost"])
            pv = client.post("/api/erp-receive/preview", json={**body, "update_cost": True}).json()
            self.assertTrue(pv["update_cost"])
            r = client.post("/api/erp-receive/create", json={**body, "update_cost": False, "client_token": "c1"})
            self.assertEqual(r.status_code, 200, r.text)
            self.assertFalse(r.json()["update_cost"])
        self.assertEqual(self.ware("AC-2")["TotalCost"], Decimal(100))


class TaxCurrencyTests(ErpCase):
    """v2026.11.04.1：課稅別照採購單、外幣採購單（依 CHIComp03 實單 RM-20261023001 / RM-20261016002）。"""

    def set_po(self, **kw):
        self.rows("ordBillMain")[0].update(kw)

    def acc(self, n):
        return next(x for x in self.rows("comBillAccounts") if x["FundBillNo"] == n)

    def test_tax_free_po_gives_zero_tax(self):
        self.set_po(TaxType=2)
        r = er.preview_receive(self.req())
        self.assertEqual((r["totals"]["sum_tax"], r["totals"]["total"]), (0.0, 2400.0))
        self.assertEqual((r["tax_type"], r["mode"], r["currency"]), (2, "local", "NTD"))
        self.assertIn("稅額 0", r["tax_label"])
        self.assertTrue(any(w["code"] == "tax_free" for w in r["warnings"]))
        res = er.create_receive(self.req(), "t", "1.2.3.4")
        n = res["rm_no"]
        acc = self.acc(n)
        self.assertEqual((acc["Total"], acc["Tax"], acc["TaxType"], acc["CurrID"]), (Decimal(2400), 0, 2, "NTD"))
        stk = next(x for x in self.rows("stkBillMain") if x["BillNO"] == n)
        self.assertEqual((stk["SumAmtATax"], stk["TaxType"]), (Decimal(2400), 2))
        rec = [x for x in self.rows("comProdRec") if x["BillNO"] == n]
        self.assertTrue(rec and all(x["TaxAmt"] == 0 and x["MLTaxAmt"] == 0 for x in rec))

    def test_taxed_po_keeps_tax_type_zero(self):
        res = er.create_receive(self.req(), "t", "1.2.3.4")
        acc = self.acc(res["rm_no"])
        self.assertEqual((acc["Tax"], acc["TaxType"]), (Decimal(120), 0))

    def test_mixed_tax_types_rejected(self):
        self.rows("ordBillMain")[1].update(TaxType=1)
        with self.assertRaises(er.ReceiveValidationError) as cm:
            er.preview_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 1}, {"po_no": "PO-2", "row_no": 1, "qty": 1}]))
        self.assertIn("課稅別", str(cm.exception))

    def usd_setup(self, tax_type, price="0.47", rate="30.385"):
        self.set_po(CurrID="USD", ExchRate=Decimal("30.385"), TaxType=tax_type)
        self.rows("ordBillSub")[0].update(Price=Decimal(price))
        self.erp.table("comCurrencySys").append({"CurrencyID": "USD", "BuyInRate": Decimal(rate), "FixedRate": Decimal(rate),
                                            "AmountDeciDigits": 3})
        self.rows("comCustAccounts").append({"Flag": 2, "SysID": 2, "ID": "CS007", "CurrID": "USD",
                                             "CurReceivable": Decimal("100"), "LocCurReceivable": Decimal("3000")})

    def test_usd_foreign_bill_like_rm_20261023001(self):
        # RM-20261023001：0.47 USD × 1010 = 474.7、匯率 32.215 → MLPrice 15.141、MLAmount 15292、稅 0
        self.usd_setup(1)
        self.rows("ordBillSub")[0].update(Quantity=Decimal(1010), QtyRemain=Decimal(1010))
        req = self.req([{"po_no": "PO-1", "row_no": 1, "qty": 1010}], exch_rate="32.215", entry_ccy="USD")
        r = er.preview_receive(req)
        self.assertEqual((r["mode"], r["currency"], r["exch_rate"], r["rate_source"]), ("foreign", "USD", 32.215, "manual"))
        self.assertEqual((r["totals"]["sum_amount"], r["totals"]["sum_tax"], r["totals"]["local_total"]), (474.7, 0.0, 15292.0))
        line = r["lines"][0]
        self.assertEqual((line["price"], line["amount"], line["ml_price"], line["ml_amount"]), (0.47, 474.7, 15.1411, 15292.0))
        res = er.create_receive(req, "t", "1.2.3.4")
        n = res["rm_no"]
        acc = self.acc(n)
        self.assertEqual((acc["CurrID"], acc["ExchRate"], acc["Total"], acc["Tax"], acc["LocalTotal"], acc["TaxType"]),
                         ("USD", Decimal("32.215"), Decimal("474.7"), 0, Decimal(15292), 1))
        stk = next(x for x in self.rows("stkBillMain") if x["BillNO"] == n)
        self.assertEqual((stk["SumAmtATax"], stk["TaxType"]), (Decimal("474.7"), 1))
        sub = next(x for x in self.rows("stkBillSub") if x["BillNO"] == n)
        self.assertEqual(sub["StkMlAmount"], Decimal(15292))
        rec = next(x for x in self.rows("comProdRec") if x["BillNO"] == n)
        self.assertEqual((rec["Price"], rec["Amount"], rec["MLAmount"], rec["CostForAcc"], rec["TaxAmt"]),
                         (Decimal("0.47"), Decimal("474.7"), Decimal(15292), Decimal(15292), 0))
        cust = next(x for x in self.rows("comCustAccounts") if x["ID"] == "CS007" and x["CurrID"] == "USD")
        self.assertEqual((cust["CurReceivable"], cust["LocCurReceivable"]), (Decimal("574.7"), Decimal(18292)))
        ntd = next(x for x in self.rows("comCustAccounts") if x["ID"] == "CS007" and x["CurrID"] == "NTD")
        self.assertEqual(ntd["CurReceivable"], Decimal(2520))

    def test_usd_rate_prefilled_from_buy_in_rate(self):
        # v2026.11.26.1：沒輸入匯率預帶正航幣別檔 BuyInRate（像正航預設），可改；打台幣進貨單匯率 1、打美金進貨單匯率 = 預帶匯率
        for entry, mode, bill_curr, bill_rate in (("NTD", "convert", "NTD", Decimal(1)), ("USD", "foreign", "USD", Decimal(31))):
            with self.subTest(entry_ccy=entry):
                self.erp.table("comCurrencySys").clear()
                self.usd_setup(1, rate="31")
                self.rows("ordBillSub")[0].update(QtyRemain=Decimal(1000))  # 第一輪收料扣掉的剩餘量補回
                req = self.req(entry_ccy=entry, confirm_repeat=True)
                r = er.preview_receive(req)
                self.assertEqual((r["mode"], r["exch_rate"], r["rate_source"], r["rate_required"]), (mode, 31.0, "currency_default", False))
                self.assertFalse(any(w["code"] == "rate_required" for w in r["warnings"]))
                res = er.create_receive(req, "t", "1.2.3.4")
                acc = self.acc(res["rm_no"])
                self.assertEqual((acc["CurrID"], acc["ExchRate"]), (bill_curr, bill_rate))

    def test_usd_rate_blocked_when_buy_in_rate_zero(self):
        # BuyInRate 是 0 才照舊要求輸入（FixedRate 只當參考）
        for tax_type in (1, 0):
            with self.subTest(tax_type=tax_type):
                self.erp.table("comCurrencySys").clear()
                self.usd_setup(tax_type, rate="31")
                self.erp.table("comCurrencySys")[0].update(BuyInRate=Decimal(0))
                r = er.preview_receive(self.req())
                self.assertTrue(r["rate_required"])
                self.assertEqual((r["exch_rate"], r["rate_source"]), (0.0, "missing"))
                self.assertEqual(r["rate_hint"], {"po": 30.385, "currency": 31.0})
                self.assertTrue(any(w["code"] == "rate_required" for w in r["warnings"]))
                before = len(self.rows("stkBillMain"))
                with self.assertRaises(er.ReceiveValidationError) as cm:
                    er.create_receive(self.req(), "t", "1.2.3.4")
                self.assertIn("發票匯率", str(cm.exception))
                self.assertEqual(len(self.rows("stkBillMain")), before)

    def test_entered_rate_used_and_stored(self):
        from app import database as db
        self.usd_setup(0, price="19.3")
        req = self.req([{"po_no": "PO-1", "row_no": 1, "qty": 10}], exch_rate="32.505")
        r = er.preview_receive(req)
        self.assertFalse(r["rate_required"])
        self.assertEqual((r["exch_rate"], r["rate_source"], r["lines"][0]["price"]), (32.505, "manual", 627.3465))
        er.create_receive(req, "t", "1.2.3.4")
        rec = db.list_erp_receipts(1)[0]
        # 課稅別 0 預設打台幣：本機紀錄存正航進貨單幣別 NTD / 匯率 1，輸入的匯率存 convert_rate
        self.assertEqual((rec["status"], rec["currency"], rec["exch_rate"], rec["po_currency"], rec["convert_rate"], rec["price_ntd"]),
                         ("ok", "NTD", 1.0, "USD", 32.505, 0))

    def test_ntd_po_has_no_rate(self):
        from app import database as db
        r = er.preview_receive(self.req())
        self.assertEqual((r["mode"], r["rate_required"], r["rate_hint"]), ("local", False, None))
        er.create_receive(self.req(), "t", "1.2.3.4")
        rec = db.list_erp_receipts(1)[0]
        self.assertEqual((rec["currency"], rec["exch_rate"], rec["po_currency"], rec["convert_rate"], rec["price_ntd"]),
                         ("NTD", 1.0, "NTD", None, 0))

    # v2026.11.24.10：本機紀錄 currency / exch_rate = 正航 comBillAccounts 的 CurrID / ExchRate（IM-20261124003、IM-20261112001 存成 USD）
    def _last_receipt(self, res):
        from app import database as db
        rec = db.list_erp_receipts(1)[0]
        acc = self.acc(res["rm_no"])
        self.assertEqual((rec["currency"], rec["exch_rate"]), (acc["CurrID"], float(acc["ExchRate"])))
        return rec

    def test_history_price_ntd_stores_ntd_bill(self):
        from app.services import rm_print_data
        self._ntd_price_setup(0)
        self.set_po(ExchRate=Decimal("30.385"))
        res = er.create_receive(self._ntd_price_req(), "t", "1.2.3.4")
        self.assertEqual((res["currency"], res["exch_rate"], res["bill_exch_rate"], res["po_currency"]), ("NTD", 1.0, 1.0, "USD"))
        rec = self._last_receipt(res)
        self.assertEqual((rec["currency"], rec["exch_rate"], rec["po_currency"], rec["convert_rate"], rec["price_ntd"]),
                         ("NTD", 1.0, "USD", None, 1))
        self.assertEqual(rm_print_data.from_local(rec)["currency"], "NTD")

    def test_history_convert_stores_ntd_bill_and_convert_rate(self):
        self.usd_setup(0, price="0.11")
        res = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 10}], exch_rate="32.89"), "t", "1.2.3.4")
        self.assertEqual((res["mode"], res["currency"], res["exch_rate"], res["bill_exch_rate"]), ("convert", "NTD", 32.89, 1.0))
        rec = self._last_receipt(res)
        self.assertEqual((rec["currency"], rec["exch_rate"], rec["po_currency"], rec["convert_rate"], rec["price_ntd"]),
                         ("NTD", 1.0, "USD", 32.89, 0))

    def test_history_foreign_stores_usd_and_invoice_rate(self):
        self.usd_setup(1)
        res = er.create_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 10}], exch_rate="32.215", entry_ccy="USD"),
                                "t", "1.2.3.4")
        self.assertEqual((res["mode"], res["currency"], res["exch_rate"], res["bill_exch_rate"]), ("foreign", "USD", 32.215, 32.215))
        rec = self._last_receipt(res)
        self.assertEqual((rec["currency"], rec["exch_rate"], rec["po_currency"], rec["convert_rate"], rec["price_ntd"]),
                         ("USD", 32.215, "USD", None, 0))

    def test_preview_price_ntd_usd_po_is_ntd_rate_1(self):
        self._ntd_price_setup(0)
        r = er.preview_receive(self._ntd_price_req())
        self.assertEqual((r["mode"], r["currency"], r["exch_rate"], r["bill_exch_rate"], r["po_currency"]),
                         ("convert", "NTD", 1.0, 1.0, "USD"))

    def test_mixed_currency_message_says_split(self):
        self.rows("ordBillMain")[1].update(CurrID="USD")
        with self.assertRaises(er.ReceiveValidationError) as cm:
            er.preview_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 1}, {"po_no": "PO-2", "row_no": 1, "qty": 1}]))
        self.assertIn("分開收料", str(cm.exception))

    def test_usd_taxed_po_becomes_ntd_bill_like_rm_20261016002(self):
        # RM-20261016002（P0304）：19.3 USD × 32.45 = 626.285 NTD、稅 5%、單據台幣
        self.usd_setup(0, price="19.3")
        req = self.req([{"po_no": "PO-1", "row_no": 1, "qty": 10}], exch_rate="32.45")
        r = er.preview_receive(req)
        self.assertEqual((r["mode"], r["currency"], r["po_currency"], r["exch_rate"]), ("convert", "NTD", "USD", 32.45))
        line = r["lines"][0]
        self.assertEqual((line["src_price"], line["price"], line["amount"], line["tax"]), (19.3, 626.285, 6263.0, 313.0))
        self.assertTrue(any(w["code"] == "currency_converted" for w in r["warnings"]))
        res = er.create_receive(req, "t", "1.2.3.4")
        acc = self.acc(res["rm_no"])
        self.assertEqual((acc["CurrID"], acc["ExchRate"], acc["Total"], acc["Tax"], acc["LocalTotal"], acc["TaxType"]),
                         ("NTD", Decimal(1), Decimal(6263), Decimal(313), Decimal(6263), 0))
        cust = next(x for x in self.rows("comCustAccounts") if x["ID"] == "CS007" and x["CurrID"] == "NTD")
        self.assertEqual(cust["CurReceivable"], Decimal(2520 + 6576))

    def test_usd_taxed_po_entry_usd_is_tax_free_like_rm_20261023001(self):
        # v2026.11.16.5：USD + 課稅別 0（國內廠商）選打美金 → 美金進貨單、免稅、課稅別 1、匯率 = 發票匯率
        self.usd_setup(0)
        self.rows("ordBillSub")[0].update(Quantity=Decimal(1010), QtyRemain=Decimal(1010))
        req = self.req([{"po_no": "PO-1", "row_no": 1, "qty": 1010}], exch_rate="32.215", entry_ccy="USD")
        r = er.preview_receive(req)
        self.assertEqual((r["mode"], r["currency"], r["exch_rate"], r["entry_ccy"], r["entry_ccy_default"]),
                         ("foreign", "USD", 32.215, "USD", "NTD"))
        self.assertEqual((r["tax_type"], r["po_tax_type"], r["entry_ccy_choosable"]), (1, 0, True))
        self.assertIn("免稅", r["tax_label"])
        self.assertIn("課稅別 1", r["tax_label"])
        self.assertEqual((r["totals"]["sum_amount"], r["totals"]["sum_tax"], r["totals"]["local_tax"], r["totals"]["local_total"]),
                         (474.7, 0.0, 0.0, 15292.0))
        line = r["lines"][0]
        self.assertEqual((line["price"], line["amount"], line["tax"], line["ml_price"], line["ml_amount"]),
                         (0.47, 474.7, 0.0, 15.1411, 15292.0))
        self.assertTrue(any(w["code"] == "tax_free" and "課稅別 1" in w["message"] for w in r["warnings"]))
        res = er.create_receive(req, "t", "1.2.3.4")
        n = res["rm_no"]
        acc = self.acc(n)
        self.assertEqual((acc["CurrID"], acc["ExchRate"], acc["Total"], acc["Tax"], acc["LocalTotal"], acc["LocalTax"], acc["TaxType"]),
                         ("USD", Decimal("32.215"), Decimal("474.7"), 0, Decimal(15292), 0, 1))
        stk = next(x for x in self.rows("stkBillMain") if x["BillNO"] == n)
        self.assertEqual((stk["SumAmtATax"], stk["SumNum"], stk["TaxType"]), (Decimal("474.7"), Decimal(1010), 1))
        sub = next(x for x in self.rows("stkBillSub") if x["BillNO"] == n)
        self.assertEqual(sub["StkMlAmount"], Decimal(15292))
        rec = next(x for x in self.rows("comProdRec") if x["BillNO"] == n)
        self.assertEqual((rec["Price"], rec["Amount"], rec["TaxAmt"], rec["TaxRate"], rec["MLAmount"], rec["MLTaxAmt"], rec["CostForAcc"]),
                         (Decimal("0.47"), Decimal("474.7"), 0, Decimal("0.05"), Decimal(15292), 0, Decimal(15292)))

    def test_usd_tax_free_po_entry_ntd_converts_with_5pct(self):
        # USD + 課稅別 1（國外廠商）選打台幣 → 台幣進貨單、單價 = USD × 匯率、課稅別 0、稅 5%（公式同 RM-20261016002）
        self._check_entry_ntd("0.05")

    def test_usd_tax_free_po_entry_ntd_zero_tax_rate_still_5pct(self):
        # 採購單列稅率存 0 時，選打台幣仍照台幣方式 5%
        self._check_entry_ntd("0")

    def _check_entry_ntd(self, tax_rate):
        self.usd_setup(1, price="19.3")
        self.rows("ordBillSub")[0].update(TaxRate=Decimal(tax_rate))
        req = self.req([{"po_no": "PO-1", "row_no": 1, "qty": 10}], exch_rate="32.45", entry_ccy="NTD")
        r = er.preview_receive(req)
        self.assertEqual((r["mode"], r["currency"], r["po_currency"], r["exch_rate"], r["entry_ccy"], r["entry_ccy_default"]),
                         ("convert", "NTD", "USD", 32.45, "NTD", "NTD"))
        self.assertEqual((r["tax_type"], r["po_tax_type"]), (0, 1))
        line = r["lines"][0]
        self.assertEqual((line["src_price"], line["price"], line["amount"], line["tax"], line["tax_rate"]),
                         (19.3, 626.285, 6263.0, 313.0, 0.05))
        self.assertEqual((r["totals"]["sum_tax"], r["totals"]["total"]), (313.0, 6576.0))
        self.assertTrue(any(w["code"] == "tax_by_entry_ccy" for w in r["warnings"]))
        self.assertFalse(any(w["code"] == "tax_free" for w in r["warnings"]))
        res = er.create_receive(req, "t", "1.2.3.4")
        n = res["rm_no"]
        acc = self.acc(n)
        self.assertEqual((acc["CurrID"], acc["ExchRate"], acc["Total"], acc["Tax"], acc["LocalTotal"], acc["LocalTax"], acc["TaxType"]),
                         ("NTD", Decimal(1), Decimal(6263), Decimal(313), Decimal(6263), Decimal(313), 0))
        stk = next(x for x in self.rows("stkBillMain") if x["BillNO"] == n)
        self.assertEqual((stk["SumAmtATax"], stk["TaxType"]), (Decimal(6576), 0))
        rec = next(x for x in self.rows("comProdRec") if x["BillNO"] == n)
        self.assertEqual((rec["Price"], rec["Amount"], rec["TaxAmt"], rec["MLPrice"], rec["MLAmount"]),
                         (Decimal("626.285"), Decimal(6263), Decimal(313), Decimal("626.285"), Decimal(6263)))

    # v2026.11.20.14：USD 採購單打台幣、單價直接是台幣（現貨報台幣價），不用匯率（同 RM-20220712001 / RM-20221004002）
    def _ntd_price_setup(self, tax_type):
        self.usd_setup(tax_type, price="0.11")
        self.set_po(ExchRate=Decimal("30.39"))
        self.rows("ordBillSub")[0].update(Quantity=Decimal(18000), QtyRemain=Decimal(18000), Discount=Decimal(1))

    def _ntd_price_req(self, **kw):
        return self.req([{"po_no": "PO-1", "row_no": 1, "qty": 18000, "price": 8.5}], price_ntd=True, **kw)

    def _check_ntd_price(self, r):
        self.assertEqual((r["mode"], r["currency"], r["po_currency"], r["exch_rate"], r["rate_source"], r["rate_required"],
                          r["price_ntd"], r["tax_type"]), ("convert", "NTD", "USD", 1.0, "ntd_price", False, True, 0))
        line = r["lines"][0]
        self.assertEqual((line["price"], line["src_price"], line["po_price"], line["amount"], line["tax"], line["ml_price"],
                          line["ml_amount"]), (8.5, 0.11, 0.11, 153000.0, 7650.0, 8.5, 153000.0))
        self.assertEqual((r["totals"]["sum_amount"], r["totals"]["sum_tax"], r["totals"]["total"], r["totals"]["local_total"]),
                         (153000.0, 7650.0, 160650.0, 160650.0))
        codes = [w["code"] for w in r["warnings"]]
        self.assertIn("price_ntd", codes)
        for absent in ("rate_required", "price_diff", "currency_converted"):
            self.assertNotIn(absent, codes)

    def test_price_ntd_entry_ntd_without_rate(self):
        self._ntd_price_setup(1)
        req = self._ntd_price_req(entry_ccy="NTD")
        self._check_ntd_price(er.preview_receive(req))
        res = er.create_receive(req, "t", "1.2.3.4")
        n = res["rm_no"]
        acc = self.acc(n)
        self.assertEqual((acc["CurrID"], acc["ExchRate"], acc["Total"], acc["Tax"], acc["LocalTotal"], acc["TaxType"]),
                         ("NTD", Decimal(1), Decimal(153000), Decimal(7650), Decimal(153000), 0))
        stk = next(x for x in self.rows("stkBillMain") if x["BillNO"] == n)
        self.assertEqual((stk["SumAmtATax"], stk["TaxType"]), (Decimal(160650), 0))
        rec = next(x for x in self.rows("comProdRec") if x["BillNO"] == n)
        self.assertEqual((rec["Price"], rec["MLPrice"], rec["Amount"], rec["MLAmount"], rec["TaxAmt"], rec["TaxRate"]),
                         (Decimal("8.5"), Decimal("8.5"), Decimal(153000), Decimal(153000), Decimal(7650), Decimal("0.05")))
        self.assertEqual(rec["DisCount"], round(Decimal(1) * Decimal("8.5") / (Decimal("0.11") * Decimal("30.39")), 4))
        sub = self.rows("ordBillSub")[0]
        self.assertEqual((sub["QtyRemain"], sub["Price"]), (0, Decimal("0.11")))  # 採購單單價維持美金

    def test_price_ntd_taxed_po_default_convert(self):
        self._ntd_price_setup(0)
        self.rows("ordBillSub")[0].update(TaxRate=Decimal("0.05"))
        r = er.preview_receive(self._ntd_price_req())
        self._check_ntd_price(r)
        self.assertEqual(r["entry_ccy"], "NTD")
        res = er.create_receive(self._ntd_price_req(), "t", "1.2.3.4")
        self.assertEqual(self.acc(res["rm_no"])["ExchRate"], Decimal(1))

    def test_price_ntd_requires_ntd_price(self):
        self._ntd_price_setup(0)
        before = len(self.rows("comBillAccounts"))
        for lines in ([{"po_no": "PO-1", "row_no": 1, "qty": 18000}], [{"po_no": "PO-1", "row_no": 1, "qty": 18000, "price": 0.11}]):
            req = self.req(lines, price_ntd=True, entry_ccy="NTD")
            with self.assertRaises(er.ReceiveValidationError) as cm:
                er.preview_receive(req)
            self.assertIn("台幣單價", str(cm.exception))
            with self.assertRaises(er.ReceiveValidationError):
                er.create_receive(req, "t", "1.2.3.4")
        self.assertEqual(len(self.rows("comBillAccounts")), before)

    def test_price_ntd_with_entry_usd_rejected(self):
        with self.assertRaises(er.ReceiveValidationError) as cm:
            er.normalize_request(self.req(price_ntd=True, entry_ccy="USD"))
        self.assertIn("price_ntd requires entry_ccy NTD", str(cm.exception))

    def test_price_ntd_false_unchanged(self):
        self._ntd_price_setup(0)
        lines = [{"po_no": "PO-1", "row_no": 1, "qty": 18000, "price": 8.5}]
        a = er.preview_receive(self.req(lines, entry_ccy="NTD"))
        b = er.preview_receive(self.req(lines, entry_ccy="NTD", price_ntd=False))
        # 沒勾「單價是台幣」：照 USD 單價 × 匯率（預帶正航幣別檔 30.385）
        self.assertEqual((a["rate_required"], a["rate_source"], a["exch_rate"]), (False, "currency_default", 30.385))
        self.assertNotIn("rate_required", [w["code"] for w in a["warnings"]])
        self.assertFalse(a["price_ntd"])
        for k in ("mode", "exch_rate", "rate_source", "lines", "totals", "warnings"):
            self.assertEqual(a[k], b[k], k)

    def test_price_ntd_ignored_for_ntd_po(self):
        a = er.preview_receive(self.req())
        b = er.preview_receive(self.req(price_ntd=True))
        self.assertEqual((b["mode"], b["price_ntd"]), ("local", False))
        for k in ("lines", "totals", "warnings", "exch_rate"):
            self.assertEqual(a[k], b[k], k)

    def test_price_ntd_in_fingerprint(self):
        a = er._fingerprint("CHIComp13", er.normalize_request(self.req(entry_ccy="NTD", price_ntd=True)), "")
        b = er._fingerprint("CHIComp13", er.normalize_request(self.req(entry_ccy="NTD")), "")
        self.assertNotEqual(a, b)

    # v2026.11.26.1：沒送 entry_ccy 一律預設打台幣（convert、課稅別 0、稅 5%），不看採購單課稅別；送 NTD 結果完全相同
    def test_entry_ccy_omitted_taxed_po_defaults_ntd(self):
        self._check_default(0)

    def test_entry_ccy_omitted_tax_free_po_defaults_ntd(self):
        self._check_default(1)

    def test_entry_ccy_omitted_tax_type_4_defaults_ntd(self):
        self._check_default(4)

    def test_entry_ccy_omitted_like_po_20260722005_defaults_ntd_convert(self):
        # PO-20260722005 #1（P0317、UC-F0021A、2000 × 18.7 USD、課稅別 4）：以前預設打美金，現在預設打台幣、匯率預帶 30.385
        self.usd_setup(4, price="18.7")
        self.rows("ordBillSub")[0].update(Quantity=Decimal(2000), QtyRemain=Decimal(2000), TaxRate=Decimal("0.05"))
        r = er.preview_receive(self.req([{"po_no": "PO-1", "row_no": 1, "qty": 2000}]))
        self.assertEqual((r["mode"], r["currency"], r["po_currency"], r["entry_ccy"], r["entry_ccy_default"], r["tax_type"]),
                         ("convert", "NTD", "USD", "NTD", "NTD", 0))
        self.assertEqual((r["exch_rate"], r["rate_source"], r["rate_required"]), (30.385, "currency_default", False))
        line = r["lines"][0]
        self.assertEqual((line["src_price"], line["price"], line["amount"], line["tax"]), (18.7, 568.1995, 1136399.0, 56820.0))
        self.assertEqual(r["totals"]["total"], 1193219.0)

    def _check_default(self, tax_type):
        self.usd_setup(tax_type, price="19.3")
        a = er.preview_receive(self.req(exch_rate="32.45"))
        b = er.preview_receive(self.req(exch_rate="32.45", entry_ccy="NTD"))
        c = er.preview_receive(self.req(exch_rate="32.45", entry_ccy=""))
        self.assertEqual((a["mode"], a["tax_type"], a["entry_ccy"], a["entry_ccy_default"]), ("convert", 0, "NTD", "NTD"))
        for other in (b, c):
            for k in ("mode", "currency", "exch_rate", "tax_type", "tax_label", "lines", "totals", "warnings"):
                self.assertEqual(a[k], other[k], k)

    def test_entry_ccy_validation_and_non_usd(self):
        self.assertEqual(er.normalize_request(self.req(entry_ccy="usd"))["entry_ccy"], "USD")
        self.assertIsNone(er.normalize_request(self.req(entry_ccy=""))["entry_ccy"])
        self.assertIsNone(er.normalize_request(self.req())["entry_ccy"])
        for bad in ("EUR", "美金", "x"):
            with self.assertRaises(er.ReceiveValidationError) as cm:
                er.normalize_request(self.req(entry_ccy=bad))
            self.assertIn("entry_ccy", str(cm.exception))
        # 台幣採購單送了 entry_ccy：忽略，照 local
        for ccy in ("USD", "NTD"):
            r = er.preview_receive(self.req(entry_ccy=ccy))
            self.assertEqual((r["mode"], r["currency"], r["tax_type"], r["entry_ccy"], r["entry_ccy_choosable"]),
                             ("local", "NTD", 0, None, False))
            self.assertEqual(r["totals"]["sum_tax"], 120.0)
        # 其他外幣（EUR）不開放選擇：照課稅別自動判斷
        self.set_po(CurrID="EUR", ExchRate=Decimal("35"), TaxType=0)
        r = er.preview_receive(self.req(exch_rate="35", entry_ccy="USD"))
        self.assertEqual((r["mode"], r["entry_ccy"], r["entry_ccy_choosable"]), ("convert", None, False))

    def test_entry_ccy_in_fingerprint(self):
        a = er._fingerprint("CHIComp13", er.normalize_request(self.req(exch_rate="32", entry_ccy="USD")), "")
        b = er._fingerprint("CHIComp13", er.normalize_request(self.req(exch_rate="32", entry_ccy="NTD")), "")
        c = er._fingerprint("CHIComp13", er.normalize_request(self.req(exch_rate="32")), "")
        self.assertEqual(len({a, b, c}), 3)

    def test_rate_in_fingerprint_and_validation(self):
        with self.assertRaises(er.ReceiveValidationError):
            er.normalize_request(self.req(exch_rate="0"))
        a = er._fingerprint("CHIComp13", er.normalize_request(self.req(exch_rate="32")), "")
        b = er._fingerprint("CHIComp13", er.normalize_request(self.req(exch_rate="33")), "")
        c = er._fingerprint("CHIComp13", er.normalize_request(self.req()), "")
        self.assertEqual(len({a, b, c}), 3)
