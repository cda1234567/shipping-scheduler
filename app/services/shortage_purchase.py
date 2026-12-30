"""缺料採購：寫入主檔 / 生成發料單之後，列出哪些料要買，勾選後依供應商各開一張正航採購單。

流程：選訂單 → build_shortage_list（彙整需求、加有效待調撥、扣 ST 現有（需求本身不扣在途，在途僅用於抵扣前批待調撥）、解析供應商 / 單價 / 預計進貨日）
有效待調撥（12/16 Andy）：待調撥依 allocate_batches 拆成各批次後，逐批先抵該批指定在途（erp_po_line_allocations 裡 order_id>0 且屬於該批的分配），
再抵共用的未指定在途（ordBillSub Flag=4 QtyRemain − 該行所有 order_id>0 分配量；同一筆在途不重複抵兩批，分配給非待調撥批次的量保留不拿來抵）。
料還沒到的前批不算佔用 ST；正航查不到時可抵在途當 0（退回舊算法）並附警告。
缺 = max(0, 需求 + 有效待調撥 − ST)，再套 MOQ（建議量 = ceil(缺 / MOQ) × MOQ，多出來的標「MOQ 進位」，不另列多買）。
待調撥原始量見 st_pending_transfer（截止批次之後網站已扣、正航還沒調撥的量）。
→ 使用者勾選 → erp_purchase.preview_many 預覽 → create_many 逐張寫入（每張獨立 transaction）。

預計進貨日（以「最早出貨日的訂單」為準）：
- 打件料：出貨日往前 1 個月（月底則取該月底，如 3/31→2/28），再取「不晚於該日的最近一個 26 日」。
- 後段料：出貨日 - 21 天。
- 推算日早於今天（台北時區）時改用今天，並保留原推算日（original_pre_in_date / date_adjusted），不再標記過期。
- 所有預計進貨日再套用台灣辦公日曆（tw_holidays.shift_due_date）：遇假日往前移到最近的上班日，不早於今天
  （今天不是上班日則取今天之後第一個上班日）；原因放 due_shift_reason(s)。
- 有生效「後段加工對應」（postprocess_links）的鈞洋件：加工件預交日 = 出貨日 - 21 天（clamp 今天），
  鈞洋件預交日 = 加工件預交日 - 4 天（clamp 今天），各自再套用假日規則；清單每列附 postprocess（加工件資訊）。

打件 / 後段的自動判斷（classify_part，人工指定優先，存於 part_purchase_categories）：
- 打件（smt）：料號前兩碼為 EC / IC / UC / PB，或品名（不分大小寫）含
  0201 0402 0603 0805 1206 SMD SMT SOT QFN QFP BGA SOP TSSOP PCB 電容 電阻 電感。
- 其餘為後段（backend）：OC 外殼 / 螺絲、PK 包材、SP 印刷外殼、AC 線組、RC、CM / CF 標籤、
  SS / GH 壓著端子等。
"""
from __future__ import annotations

import calendar
import json
import logging
import re
from collections import Counter
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple

from .. import database as db
from . import erp_outcome, erp_purchase, erp_stock, low_stock, moq as moq_service, part_conversion, po_duplicates, postprocess, st_pending_transfer, tw_holidays
from .shortage_rules import summarize_requested_supply
from .local_time import local_now

logger = logging.getLogger(__name__)

# 缺料採購的寫入目標：ERP_SHORTAGE_PO_TARGET（沒設定 = 同開採購單的 ERP_WRITE_TARGET）
SHORTAGE_KIND = "shortage"
MAX_GROUPS = 20
IN_CHUNK = 200
SMT_PREFIXES = ("EC", "IC", "UC", "PB")
_SIZE_RE = re.compile(r"(?<!\d)(?:0201|0402|0603|0805|1206)(?!\d)")
_KEYWORD_RE = re.compile(r"SMD|SMT|SOT|QFN|QFP|BGA|SOP|TSSOP|PCB|電容|電阻|電感", re.IGNORECASE)
CATEGORY_LABELS = {"smt": "打件", "backend": "後段"}
SUPPLIER_SOURCE_LABELS = {"master": "主檔", "last_po": "最近採購", "none": "未設定"}


# ── 日期規則（純函式）────────────────────────────────────────────────────────

def _minus_one_month(d: date) -> date:
    year, month = (d.year - 1, 12) if d.month == 1 else (d.year, d.month - 1)
    return date(year, month, min(d.day, calendar.monthrange(year, month)[1]))


def smt_pre_in_date(ship: date) -> date:
    """打件料預計進貨日：出貨日 -1 個月後，取不晚於該日的最近一個 26 日。"""
    d = _minus_one_month(ship)
    if d.day >= 26:
        return date(d.year, d.month, 26)
    prev = _minus_one_month(date(d.year, d.month, 1))
    return date(prev.year, prev.month, 26)


def backend_pre_in_date(ship: date) -> date:
    return ship - timedelta(days=21)


def pre_in_date_for(category: str, ship: date) -> date:
    return smt_pre_in_date(ship) if category == "smt" else backend_pre_in_date(ship)


def clamp_pre_in_date(pre_in: date, today: date) -> Tuple[date, bool]:
    """推算日早於今天就改用今天；回傳 (採用日期, 是否被調整)。等於今天或更晚則不變。"""
    return (today, True) if pre_in < today else (pre_in, False)


def parse_ship_date(value: Any) -> Optional[date]:
    text = str(value or "").strip().replace("/", "-")[:10]
    try:
        return datetime.strptime(text, "%Y-%m-%d").date()
    except ValueError:
        return None


# ── 類別 ─────────────────────────────────────────────────────────────────────

def classify_part(part_number: str, description: str = "") -> str:
    part = str(part_number or "").strip().upper()
    if part[:2] in SMT_PREFIXES:
        return "smt"
    desc = str(description or "")
    if _SIZE_RE.search(desc) or _KEYWORD_RE.search(desc):
        return "smt"
    return "backend"


# ── 採購量 → 訂單分配（僅記錄 / 顯示，不參與缺料計算）──────────────────────
#
# v2026.11.11.2 起採購量只會分到以下幾類（不再有 order_id=0 的 extra 列）：
#   order            勾選訂單的剩餘需求（ST 先抵）
#   pending_transfer 補前批待調撥（截止批次之後已發料、扣除替前批買還在途的量後 ST 不夠的部分；= 有效待調撥 − ST）
#   moq_round        MOQ 進位（建議量 − 缺；只在缺 > 0 時才會有）
#   user_over        使用者改量多買（超過 MOQ 調整後建議量的部分；只有畫面上改過數量才允許）
ALLOC_KIND_LABELS = {
    "order": "訂單",
    "pending_transfer": "補前批待調撥",
    "moq_round": "MOQ 進位",
    "user_over": "使用者改量",
    "manual": "未綁訂單",
}
OVERAGE_MOQ = "moq"
OVERAGE_USER = "user"
OVERAGE_POSTPROCESS = "postprocess"  # 清單上已有的加工件被鈞洋件連動加量（沒有手動改量）


def _qty_clean(value: float) -> float:
    return round(float(value), 6)


def _blank_alloc(qty: float, kind: str) -> Dict[str, Any]:
    return {
        "order_id": 0, "order_code": "", "model": "", "customer_po": "", "ship_date": "",
        "dispatch_session_id": 0, "qty": _qty_clean(qty), "kind": kind,
    }


def _alloc_state(
    orders: List[Dict[str, Any]], st: float, pending: float = 0.0, moq_room: float = 0.0
) -> Dict[str, Any]:
    """分配的起始狀態：ST 先依出貨日抵各訂單需求，剩下的是本次要買的。

    st 為 ST 有效庫存（負數視為 0），pending 為有效待調撥：ST 先保留給有效待調撥，
    不夠的部分（pending − max(ST, 0)）就是「補前批待調撥」；moq_room 為可記成 MOQ 進位的量。
    """
    merged: Dict[Any, Dict[str, Any]] = {}
    for o in orders:
        key = o.get("order_id")
        need = float(o.get("qty") or 0)
        if need <= 0:
            continue
        if key in merged:
            merged[key]["need"] += need
        else:
            merged[key] = {"order": o, "need": need}
    ordered = sorted(
        merged.values(),
        key=lambda m: parse_ship_date(m["order"].get("ship_date")) or date.max,
    )
    st_pos = max(float(st or 0), 0.0)
    pend = max(float(pending or 0), 0.0)
    st_left = max(st_pos - pend, 0.0)
    for m in ordered:
        used = min(st_left, m["need"])
        st_left -= used
        m["need"] -= used
    return {
        "orders": ordered,
        "gap": max(pend - st_pos, 0.0),
        "moq_room": max(float(moq_room or 0), 0.0),
    }


def _allocate_from(state: Dict[str, Any], purchase_qty: float) -> List[Dict[str, Any]]:
    """依序填：訂單（出貨日早到晚）→ 補前批待調撥 → MOQ 進位 → 使用者改量；會更新 state 供同料號下一行接續。"""
    left = max(float(purchase_qty or 0), 0.0)
    out: List[Dict[str, Any]] = []
    for m in state["orders"]:
        take = min(left, m["need"])
        if take <= 1e-9:
            continue
        left -= take
        m["need"] -= take
        o = m["order"]
        out.append({
            "order_id": o.get("order_id") or 0,
            "order_code": o.get("code") or "",
            "model": o.get("model") or "",
            "customer_po": str(o.get("po_number") or ""),
            "ship_date": str(o.get("ship_date") or ""),
            "dispatch_session_id": 0,
            "qty": _qty_clean(take),
            "kind": "order",
        })
    for key, kind in (("gap", "pending_transfer"), ("moq_room", "moq_round")):
        take = min(left, state[key])
        if take > 1e-9:
            out.append(_blank_alloc(take, kind))
            left -= take
            state[key] -= take
    if left > 1e-9:
        out.append(_blank_alloc(left, "user_over"))
    return out


def allocate_purchase_to_orders(
    orders: List[Dict[str, Any]], st: float, purchase_qty: float,
    pending: float = 0.0, moq_room: float = 0.0,
) -> List[Dict[str, Any]]:
    """把一次採購量分配給各訂單（純函式）。

    依出貨日由早到晚（空日期排最後、同日維持原順序）：先用 ST（扣掉待調撥後）依序抵各訂單需求，
    再把採購量依序填入各訂單剩餘需求；買不夠時較晚的訂單分到較少或沒有（零量不列出）。
    訂單填滿後依序記「補前批待調撥」、「MOQ 進位」（最多 moq_room），再多的記「使用者改量」。
    同一張訂單的多筆需求會合併。
    """
    return _allocate_from(_alloc_state(orders, st, pending, moq_room), purchase_qty)


def overage_breakdown(qty: float, need_qty: float, suggested_qty: float) -> Dict[str, Any]:
    """採購量超過缺的部分：MOQ 進位（≤ 建議量 − 缺）與使用者改量（> 建議量）。純函式。"""
    q = max(float(qty or 0), 0.0)
    need = max(float(need_qty or 0), 0.0)
    suggested = max(float(suggested_qty or 0), need)
    over = max(q - need, 0.0)
    moq_part = min(over, suggested - need)
    user_part = over - moq_part
    reason = OVERAGE_USER if user_part > 1e-9 else (OVERAGE_MOQ if moq_part > 1e-9 else "")
    return {
        "overage_qty": _qty_clean(over),
        "overage_reason": reason,
        "moq_round_qty": _qty_clean(moq_part),
        "user_over_qty": _qty_clean(user_part),
    }


def _st_stock_for(order_ids: List[int]) -> Tuple[Dict[str, float], Dict[str, float]]:
    """本機 ST（料號大寫）＋加回勾選訂單在 ST 同步後網站已扣的量。

    勾選的訂單已算在「需求」；同步後發料時網站已先扣本機 ST，不加回就會被扣兩次。
    回傳 (ST, 加回量)。
    """
    st_stock = {
        str(p or "").strip().upper(): float(q or 0) for p, q in db.get_st_inventory_stock().items()
    }
    added = st_pending_transfer.deducted_since_load(order_ids)
    for part, qty in added.items():
        st_stock[part] = st_stock.get(part, 0.0) + qty
    return st_stock, added


def _empty_pending_offset(pending_raw: float) -> Dict[str, Any]:
    raw = max(0.0, float(pending_raw or 0.0))
    return {
        "raw": _qty_clean(raw),
        "offset": 0.0,
        "effective": _qty_clean(raw),
        "offsets": [],
    }


def _query_open_po_lines_for_pending(
    parts: List[str],
    conversions: Dict[str, str],
    sources: Dict[str, List[str]],
    today: Optional[date] = None,
) -> Tuple[Optional[Dict[str, List[Dict[str, Any]]]], str]:
    """向正航唯讀查未結在途採購明細（ordBillSub Flag=4 QtyRemain>0，排除已結案表頭與逾期舊髒資料）。

    預交日下限沿用 low_stock.on_order_cutoff_yyyymmdd（今天 − 在途逾期排除天數，含 PreInDate=0／空皆排除）。
    回傳 ({最終料號: [{"bill_no", "row_no", "part", "qty_remain"}, ...]}, warning)。
    正航查詢失敗時回傳 (None, warning)，呼叫端退回把可抵在途當 0（= 舊算法）。
    """
    target_set = {str(p or "").strip().upper() for p in parts if str(p or "").strip()}
    if not target_set:
        return {}, ""
    raw_parts = sorted({
        str(p or "").strip().upper()
        for key in target_set
        for p in (key, *sources.get(key, []))
        if str(p or "").strip()
    })
    by_part: Dict[str, List[Dict[str, Any]]] = {}
    try:
        cutoff = low_stock.on_order_cutoff_yyyymmdd(today or local_now().date())
        with low_stock._erp_session() as conn:
            cur = conn.cursor()
            for batch in _chunks(raw_parts):
                cur.execute(
                    "SELECT s.BillNO, s.RowNO, s.ProdID, s.QtyRemain, s.PreInDate "
                    "FROM ordBillSub s WITH (NOLOCK) "
                    "JOIN ordBillMain m WITH (NOLOCK) ON m.Flag = 4 AND m.BillNO = s.BillNO "
                    "WHERE s.Flag = 4 AND m.BillStatus = 0 AND m.EndacaseDate = 0 "
                    f"AND s.QtyRemain > 0 AND s.PreInDate >= %s AND s.ProdID IN {_marks(len(batch))}",
                    (cutoff, *batch),
                )
                for bill_no, row_no, prod_id, qty_remain, pre_in_date in cur.fetchall():
                    if not low_stock.is_on_order_pre_in_valid(pre_in_date, cutoff):
                        continue
                    bill = erp_purchase._text(bill_no)
                    rno = int(row_no or 0)
                    part = part_conversion.resolve(erp_purchase._text(prod_id), conversions)
                    rem = max(0.0, float(qty_remain or 0.0))
                    if bill and rno > 0 and part in target_set and rem > 1e-9:
                        by_part.setdefault(part, []).append({
                            "bill_no": bill,
                            "row_no": rno,
                            "part": part,
                            "qty_remain": rem,
                        })
    except Exception as exc:
        logger.warning("缺料採購：查詢正航未結採購單失敗，待調撥不扣在途：%s", type(exc).__name__)
        return None, (
            f"待調撥在途抵扣：正航未結採購單查詢失敗，待調撥未扣在途（已退回舊算法；"
            f"{erp_purchase._safe_message(exc)}）"
        )
    for lines in by_part.values():
        lines.sort(key=lambda ln: (ln["bill_no"].upper(), ln["row_no"]))
    return by_part, ""


def _load_po_line_positive_allocations(
    bill_nos: Iterable[str],
    conversions: Dict[str, str],
    target_db: str,
) -> Dict[Tuple[str, int, str], List[Tuple[int, float]]]:
    """讀取本機 erp_po_line_allocations 中 order_id > 0 的分配（同 target_db、料號轉換後）。

    回傳 {(BILL_NO大寫, row_no, 最終料號): [(order_id, 分配量), ...]}（同 order_id 合併加總）。
    """
    bills_upper = sorted({str(b or "").strip().upper() for b in bill_nos if str(b or "").strip()})
    if not bills_upper or not target_db:
        return {}
    agg: Dict[Tuple[str, int, str, int], float] = {}
    with db.get_conn() as conn:
        for i in range(0, len(bills_upper), 500):
            chunk = bills_upper[i:i + 500]
            marks = ",".join("?" * len(chunk))
            rows = conn.execute(
                f"SELECT bill_no, row_no, part_number, order_id, qty "
                f"FROM erp_po_line_allocations "
                f"WHERE UPPER(TRIM(target_db)) = UPPER(?) "
                f"AND UPPER(TRIM(bill_no)) IN ({marks}) "
                f"AND order_id > 0 AND qty > 0",
                [target_db, *chunk],
            ).fetchall()
            for r in rows:
                bill = str(r["bill_no"] or "").strip().upper()
                row_no = int(r["row_no"] or 0)
                part = part_conversion.resolve(str(r["part_number"] or ""), conversions)
                oid = int(r["order_id"] or 0)
                qty = float(r["qty"] or 0.0)
                if bill and row_no > 0 and part and oid > 0 and qty > 1e-9:
                    key = (bill, row_no, part, oid)
                    agg[key] = agg.get(key, 0.0) + qty
    out: Dict[Tuple[str, int, str], List[Tuple[int, float]]] = {}
    for (bill, row_no, part, oid), qty in sorted(agg.items()):
        out.setdefault((bill, row_no, part), []).append((oid, qty))
    return out


def offset_pending_batches_with_on_order(
    pending_raw: float,
    batch_entries: List[Dict[str, Any]],
    open_po_lines: List[Dict[str, Any]],
    pos_allocs_by_line: Dict[Tuple[str, int], List[Tuple[int, float]]],
) -> Dict[str, Any]:
    """純函式：以正航未結在途採購明細扣抵各待調撥批次，回傳有效待調撥與抵扣明細。

    規則（12/16 Andy）：
    - 逐行建立可抵量：
      * 指定量：erp_po_line_allocations 裡 order_id > 0 且屬於某待調撥批次的 order → 只能抵那一批，
        量 = min(分配量, 該行 QtyRemain 剩餘)。
      * 未指定量：max(0, 該行 QtyRemain − 該行所有 order_id > 0 分配量)。order_id = 0（manual、
        pending_transfer 等）與完全沒有網站分配的正航採購單都算未指定；分配給非待調撥批次 order
        （含本次勾選 / 未發料）的量保留給它們，不拿來抵。
    - 依批次順序：每批先用指定量抵，再用共用的未指定量抵（同一筆在途不能重複抵兩批）。
    """
    raw = max(0.0, float(pending_raw or 0.0))
    if raw <= 1e-9 or not batch_entries or not open_po_lines:
        return _empty_pending_offset(raw)

    order_to_batch_idx: Dict[int, int] = {}
    for idx, be in enumerate(batch_entries):
        for oid in be.get("order_ids") or []:
            oid_int = int(oid or 0)
            if oid_int > 0:
                order_to_batch_idx[oid_int] = idx

    assigned_by_batch: Dict[int, List[Dict[str, Any]]] = {}
    unassigned_pool: List[Dict[str, Any]] = []
    line_assigned_rem: Dict[Tuple[str, int], float] = {}

    sorted_lines = sorted(
        open_po_lines,
        key=lambda ln: (str(ln.get("bill_no") or "").strip().upper(), int(ln.get("row_no") or 0)),
    )
    for ln in sorted_lines:
        bill_no = str(ln.get("bill_no") or "").strip()
        row_no = int(ln.get("row_no") or 0)
        qty_rem = max(0.0, float(ln.get("qty_remain") or 0.0))
        if not bill_no or row_no <= 0 or qty_rem <= 1e-9:
            continue
        lkey = (bill_no.upper(), row_no)
        pos_allocs = pos_allocs_by_line.get(lkey) or []
        total_pos = sum(max(0.0, float(q or 0.0)) for _oid, q in pos_allocs)
        unassigned = max(0.0, qty_rem - total_pos)
        if unassigned > 1e-9:
            unassigned_pool.append({
                "bill_no": bill_no,
                "row_no": row_no,
                "rem": unassigned,
            })
        # 同一行「指定 + 未指定」合計永不超過 QtyRemain
        line_assigned_rem[lkey] = max(0.0, qty_rem - unassigned)
        for oid, alloc_qty in pos_allocs:
            oid_int = int(oid or 0)
            aq = max(0.0, float(alloc_qty or 0.0))
            if oid_int <= 0 or aq <= 1e-9:
                continue
            bidx = order_to_batch_idx.get(oid_int)
            if bidx is None:
                continue
            assigned_by_batch.setdefault(bidx, []).append({
                "lkey": lkey,
                "bill_no": bill_no,
                "row_no": row_no,
                "order_id": oid_int,
                "qty": aq,
            })

    offsets: List[Dict[str, Any]] = []
    total_offset = 0.0
    total_effective = 0.0

    for idx, be in enumerate(batch_entries):
        batch_code = str(be.get("code") or "")
        batch_rem = max(0.0, float(be.get("pending") or 0.0))
        if batch_rem <= 1e-9:
            continue

        for entry in assigned_by_batch.get(idx) or []:
            if batch_rem <= 1e-9:
                break
            lrem = line_assigned_rem.get(entry["lkey"], 0.0)
            if lrem <= 1e-9:
                continue
            take = min(batch_rem, entry["qty"], lrem)
            if take <= 1e-9:
                continue
            line_assigned_rem[entry["lkey"]] = max(0.0, lrem - take)
            batch_rem = max(0.0, batch_rem - take)
            total_offset += take
            offsets.append({
                "batch": batch_code,
                "order_id": entry["order_id"],
                "bill_no": entry["bill_no"],
                "row_no": entry["row_no"],
                "qty": _qty_clean(take),
                "kind": "assigned",
            })

        for pool_entry in unassigned_pool:
            if batch_rem <= 1e-9:
                break
            prem = pool_entry["rem"]
            if prem <= 1e-9:
                continue
            take = min(batch_rem, prem)
            if take <= 1e-9:
                continue
            pool_entry["rem"] = max(0.0, prem - take)
            batch_rem = max(0.0, batch_rem - take)
            total_offset += take
            offsets.append({
                "batch": batch_code,
                "order_id": 0,
                "bill_no": pool_entry["bill_no"],
                "row_no": pool_entry["row_no"],
                "qty": _qty_clean(take),
                "kind": "unassigned",
            })

        total_effective += batch_rem

    return {
        "raw": _qty_clean(raw),
        "offset": _qty_clean(total_offset),
        "effective": _qty_clean(total_effective),
        "offsets": offsets,
    }


def _compute_pending_with_offsets(
    order_ids: List[int],
    keys: List[str],
    conversions: Dict[str, str],
    sources: Dict[str, List[str]],
    today: Optional[date] = None,
) -> Dict[str, Any]:
    """計算待調撥與在途抵扣（供 build_shortage_list 與 _allocation_context 共用，確保清單與開單一致）。"""
    pending_result = st_pending_transfer.compute(order_ids, conversions, include_batches=True)
    pending_parts = pending_result["parts"]
    batches_by_part = pending_result.get("batches_by_part") or {}
    warnings = list(pending_result["warnings"])

    pending_keys = [
        k for k in keys
        if float((pending_parts.get(k) or {}).get("pending") or 0.0) > 1e-9
    ]
    offsets_by_part: Dict[str, Dict[str, Any]] = {}
    if not pending_keys:
        return {
            "pending_result": pending_result,
            "offsets": offsets_by_part,
            "warnings": warnings,
        }

    open_lines_by_part, erp_warn = _query_open_po_lines_for_pending(
        pending_keys, conversions, sources, today=today
    )
    if erp_warn:
        warnings.append(erp_warn)
    if open_lines_by_part is None:
        for k in pending_keys:
            raw = float((pending_parts.get(k) or {}).get("pending") or 0.0)
            offsets_by_part[k] = _empty_pending_offset(raw)
        return {
            "pending_result": pending_result,
            "offsets": offsets_by_part,
            "warnings": warnings,
        }

    all_bill_nos = {
        ln["bill_no"]
        for lines in open_lines_by_part.values()
        for ln in lines
        if ln.get("bill_no")
    }
    erp_db = str(erp_stock.get_settings().get("database") or st_pending_transfer.PROD_TARGET).strip()
    pos_allocs = _load_po_line_positive_allocations(all_bill_nos, conversions, erp_db)

    for k in pending_keys:
        raw = float((pending_parts.get(k) or {}).get("pending") or 0.0)
        part_lines = open_lines_by_part.get(k) or []
        part_pos_allocs = {
            (bill, row_no): allocs
            for (bill, row_no, p), allocs in pos_allocs.items()
            if p == k
        }
        offsets_by_part[k] = offset_pending_batches_with_on_order(
            raw,
            batches_by_part.get(k) or [],
            part_lines,
            part_pos_allocs,
        )

    return {
        "pending_result": pending_result,
        "offsets": offsets_by_part,
        "warnings": warnings,
    }


def _allocation_context(order_ids: List[int]) -> Dict[str, Dict[str, Any]]:
    """依勾選的訂單重建每個料號的需求 / 有效待調撥 / ST / 缺 / MOQ / 建議量（與缺料清單同一套算法）。"""
    from ..routers import dispatch as dispatch_router  # 延遲載入避免循環相依

    today = local_now().date()
    groups = dispatch_router.build_dispatch_groups(order_ids, {})
    st_stock, _ = _st_stock_for(order_ids)
    mapping = part_conversion.active_map()
    sources = part_conversion.sources_by_target(mapping)
    aggregated = _aggregate(groups, mapping)
    purchasable = [k for k in aggregated if not erp_purchase.customer_supplied_reason(k)]
    pending_pack = _compute_pending_with_offsets(order_ids, purchasable, mapping, sources, today=today)
    pending = pending_pack["pending_result"]["parts"]
    offsets_by_part = pending_pack["offsets"]
    moq_info = moq_service.lookup_moq(purchasable)
    out: Dict[str, Dict[str, Any]] = {}
    for key, entry in aggregated.items():
        st = part_conversion.effective_stock(key, st_stock, sources)[0]
        pend_raw = float(pending.get(key, {}).get("pending", 0.0))
        off = offsets_by_part.get(key) or _empty_pending_offset(pend_raw)
        pend_eff = off["effective"]
        shortage = float(summarize_requested_supply(entry["need"] + pend_eff, st)["purchase_needed_qty"])
        info = moq_info.get(key)
        fields = moq_service.moq_fields(shortage, info, (info or {}).get("moq") or 0)
        out[key] = {
            "st": st,
            "pending": pend_eff,
            "pending_raw": pend_raw,
            "pending_offset_on_order": off["offset"],
            "pending_transfer_effective": pend_eff,
            "orders": entry["orders"],
            "need": entry["need"],
            "shortage": shortage,
            **fields,
        }
    return out


def _snapshot(ctx: Dict[str, Any], qty: float, qty_edited: bool, over: Dict[str, Any]) -> Dict[str, Any]:
    """開單當下每顆料的計算依據（存進 erp_purchase_orders.lines_json）。"""
    pend_raw = ctx.get("pending_raw", ctx["pending"])
    pend_eff = ctx.get("pending_transfer_effective", ctx["pending"])
    pend_off = ctx.get("pending_offset_on_order", 0.0)
    return {
        "need": _qty_clean(ctx["need"]),
        "pending_transfer": _qty_clean(pend_raw),
        "pending_offset_on_order": _qty_clean(pend_off),
        "pending_transfer_effective": _qty_clean(pend_eff),
        "st": _qty_clean(ctx["st"]),
        "shortage": _qty_clean(ctx["shortage"]),
        "need_qty": ctx["need_qty"],
        "moq": ctx["moq"],
        "moq_source": ctx["moq_source"],
        "receipt_gcd": ctx.get("receipt_gcd"),
        "receipt_count": ctx.get("receipt_count") or 0,
        "suggested_qty": ctx["suggested_qty"],
        "qty": _qty_clean(qty),
        "qty_edited": bool(qty_edited),
        **over,
    }


def _clamp_date_text(value: Any, today: date) -> Any:
    """伺服器端保險：預計進貨日早於今天一律改為今天（今天不是上班日則取之後第一個上班日）；
    用戶端可能送來過期的舊推算日。無法解析者原樣交給後續驗證；使用者自己填的未來日期不動。"""
    parsed = parse_ship_date(value)
    if not parsed:
        return value
    return tw_holidays.next_working_day(today).isoformat() if parsed < today else parsed.isoformat()


def prepare_groups(
    groups: List[Dict[str, Any]], order_ids: Optional[List[int]] = None
) -> List[Dict[str, Any]]:
    """替每個勾選行依最終數量重算 allocations、附上 shortage_snapshot，並標記來源為 shortage_po。

    沒有 order_ids、或料號不在這批訂單的需求內時，該行記成一筆 manual；
    用戶端送來的 allocations 一律忽略（以伺服器重算為準）；早於今天的預計進貨日一律改為今天。
    數量超過「缺經 MOQ 調整後的建議量」時，該行必須帶 qty_edited=true（使用者在畫面上改過）
    或 qty_linked=true（後段加工連動），否則拒絕。
    """
    today = local_now().date()
    ids = list(dict.fromkeys(int(i) for i in (order_ids or []) if i))
    context: Dict[str, Dict[str, Any]] = {}
    if ids:
        try:
            context = _allocation_context(ids)
        except Exception as exc:
            logger.warning("缺料採購：重建訂單分配失敗，改記為手動：%s", type(exc).__name__)
    # 同料號出現在多行（如拆給不同供應商）時依序接續分配：ST 只扣一次，後一行從前一行已覆蓋的需求之後開始
    state: Dict[str, Dict[str, Any]] = {}
    bought: Dict[str, float] = {}
    out = []
    for group in groups:
        lines = []
        for line in group.get("lines") or []:
            part = str(line.get("part_number") or "").strip().upper()
            qty = float(line.get("qty") or 0)
            edited = bool(line.get("qty_edited"))
            linked = bool(line.get("qty_linked"))  # 後段加工連動（鈞洋件 × 比例）讓數量變大
            ctx = context.get(part)
            extra_fields: Dict[str, Any] = {}
            if ctx:
                before = bought.get(part, 0.0)
                bought[part] = before + qty
                total = overage_breakdown(bought[part], ctx["need_qty"], ctx["suggested_qty"])
                prior = overage_breakdown(before, ctx["need_qty"], ctx["suggested_qty"])
                user_part = total["user_over_qty"] - prior["user_over_qty"]
                if user_part > 1e-9 and not (edited or linked):
                    raise erp_purchase.PoValidationError(
                        f"{part}：採購量 {_qty_clean(bought[part]):g} 超過建議量 {ctx['suggested_qty']:g}"
                        f"（缺 {ctx['need_qty']:g}，MOQ {ctx['moq']:g}），且沒有在畫面上改量；請重新產生缺料清單"
                    )
                over = {
                    "overage_qty": _qty_clean(total["overage_qty"] - prior["overage_qty"]),
                    "moq_round_qty": _qty_clean(total["moq_round_qty"] - prior["moq_round_qty"]),
                    "user_over_qty": _qty_clean(user_part),
                }
                over["overage_reason"] = (
                    (OVERAGE_USER if edited else OVERAGE_POSTPROCESS) if over["user_over_qty"] > 1e-9
                    else OVERAGE_MOQ if over["moq_round_qty"] > 1e-9 else ""
                )
                if part not in state:
                    state[part] = _alloc_state(
                        ctx["orders"], ctx["st"], ctx["pending"], ctx["suggested_qty"] - ctx["need_qty"]
                    )
                allocations = _allocate_from(state[part], qty)
                extra_fields = {**over, "shortage_snapshot": _snapshot(ctx, qty, edited, over)}
            else:
                allocations = [_blank_alloc(qty, "manual")]
            lines.append({
                **line,
                "pre_in_date": _clamp_date_text(line.get("pre_in_date"), today),
                "allocations": allocations,
                **extra_fields,
            })
        out.append({**group, "remark": "", "lines": lines, "alloc_source": "shortage_po"})
    return out


# ── 勾選行 → 採購單請求 ──────────────────────────────────────────────────────

def group_lines(
    lines: List[Dict[str, Any]],
    remarks: Optional[Dict[str, str]] = None,
    salesman: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """把勾選的行（每行帶 supplier_id）依供應商分組：同供應商所有料進同一張採購單。

    供應商順序依第一次出現；沒有供應商的行會被丟出 ValueError，不會悄悄略過。
    """
    grouped: Dict[str, List[Dict[str, Any]]] = {}
    for line in lines:
        supplier_id = str(line.get("supplier_id") or "").strip()
        if not supplier_id:
            raise ValueError(f"料號 {line.get('part_number', '')} 尚未指定供應商")
        grouped.setdefault(supplier_id, []).append({
            "part_number": line["part_number"],
            "qty": line["qty"],
            "price": line["price"],
            "pre_in_date": line["pre_in_date"],
        })
    return [
        {
            "supplier_id": supplier_id,
            "remark": "",
            "salesman": salesman,
            "lines": group,
        }
        for supplier_id, group in grouped.items()
    ]


# ── ERP 唯讀查詢（來源公司，批次 IN）─────────────────────────────────────────

def _chunks(items: List[str], size: int = IN_CHUNK) -> Iterator[List[str]]:
    for i in range(0, len(items), size):
        yield items[i:i + size]


def _marks(n: int) -> str:
    return "(" + ",".join(["%s"] * n) + ")"


def _fmt_yyyymmdd(value: Any) -> str:
    try:
        v = int(value or 0)
    except (TypeError, ValueError):
        return ""
    if v <= 0:
        return ""
    return f"{v // 10000:04d}-{v // 100 % 100:02d}-{v % 100:02d}"


def _lookup_products(conn, parts: List[str]) -> Dict[str, Dict[str, str]]:
    result: Dict[str, Dict[str, str]] = {}
    cur = conn.cursor()
    for batch in _chunks(parts):
        cur.execute(
            "SELECT ProdID, ProdName, MajorSupplier, ClassID FROM comProduct WITH (NOLOCK) "
            f"WHERE ProdID IN {_marks(len(batch))}",
            tuple(batch),
        )
        for row in cur.fetchall():
            prod_id, name, major = row[0], row[1], row[2]
            class_id = row[3] if len(row) > 3 else ""
            key = erp_purchase._text(prod_id).upper()
            if key:
                result[key] = {
                    "name": erp_purchase._text(name),
                    "major_supplier": erp_purchase._text(major),
                    "class_id": erp_purchase._text(class_id),
                }
    return result


# ── 客供料（僅料號 -TAB 結尾）：向客戶要料，不採購 ────────────────────────

DEFAULT_TAB_WARE_IDS = "002"  # TABLEAU；不含 015


def tab_ware_ids() -> List[str]:
    """客供料可用庫存的正航倉庫（env ERP_TAB_WARE_IDS，逗號分隔，預設 002）。"""
    raw = erp_stock._env("ERP_TAB_WARE_IDS", DEFAULT_TAB_WARE_IDS)
    ids = [w.strip() for w in raw.split(",") if w.strip()]
    return list(dict.fromkeys(ids)) or [DEFAULT_TAB_WARE_IDS]


def _query_tab_stock(conn, parts: List[str], ware_ids: List[str]) -> Dict[str, float]:
    """客供料在指定倉庫的庫存合計（只有 SELECT；comWareAmount，與 ST 庫存同一張表，不是 ST 001）。"""
    result: Dict[str, float] = {}
    cur = conn.cursor()
    for batch in _chunks(parts):
        cur.execute(
            "SELECT w.ProdID, SUM(w.Quantity) FROM comWareAmount AS w WITH (NOLOCK) "
            f"WHERE w.WareID IN {_marks(len(ware_ids))} AND w.ProdID IN {_marks(len(batch))} "
            "GROUP BY w.ProdID",
            (*ware_ids, *batch),
        )
        for prod_id, qty in cur.fetchall():
            key = erp_purchase._text(prod_id).upper()
            if key:
                result[key] = result.get(key, 0.0) + float(qty or 0)
    return result


def _lookup_last_po(conn, parts: List[str]) -> Dict[str, Dict[str, Any]]:
    result: Dict[str, Dict[str, Any]] = {}
    cur = conn.cursor()
    for batch in _chunks(parts):
        cur.execute(
            "SELECT ProdID, CustomerID, Price, BillNO, BillDate FROM ("
            "SELECT s.ProdID, m.CustomerID, s.Price, m.BillNO, m.BillDate, "
            "ROW_NUMBER() OVER (PARTITION BY s.ProdID ORDER BY m.BillDate DESC, m.BillNO DESC) AS rn "
            "FROM ordBillSub s WITH (NOLOCK) "
            "JOIN ordBillMain m WITH (NOLOCK) ON m.Flag = s.Flag AND m.BillNO = s.BillNO "
            f"WHERE s.Flag = 4 AND s.ProdID IN {_marks(len(batch))}) t WHERE rn = 1",
            tuple(batch),
        )
        for prod_id, supplier, price, bill_no, bill_date in cur.fetchall():
            key = erp_purchase._text(prod_id).upper()
            if key:
                result[key] = {
                    "supplier_id": erp_purchase._text(supplier),
                    "price": float(price or 0),
                    "bill_no": erp_purchase._text(bill_no),
                    "bill_date": _fmt_yyyymmdd(bill_date),
                }
    return result


def _lookup_suppliers(conn, ids: List[str]) -> Dict[str, str]:
    result: Dict[str, str] = {}
    cur = conn.cursor()
    for batch in _chunks(ids):
        cur.execute(
            "SELECT ID, ShortName, FullName FROM comCustomer WITH (NOLOCK) "
            f"WHERE Flag = 2 AND ID IN {_marks(len(batch))}",
            tuple(batch),
        )
        for sid, short, full in cur.fetchall():
            key = erp_purchase._text(sid)
            if key:
                result[key] = erp_purchase._text(short) or erp_purchase._text(full)
    return result


def resolve_supplier(
    major_supplier: str, last_po_supplier: str, suppliers: Dict[str, str]
) -> Tuple[str, str]:
    """(供應商代號, 來源)：主檔慣用供應商（須存在於正航供應商）> 最近一次採購 > 未設定。"""
    major = (major_supplier or "").strip()
    if major and major in suppliers:
        return major, "master"
    last = (last_po_supplier or "").strip()
    if last:
        return last, "last_po"
    return "", "none"


def _erp_lookups(parts: List[str], today: date) -> Dict[str, Any]:
    """所有 ERP 唯讀查詢；ERP 連不上時回空結果並附 warnings，缺料清單照常產生。

    客供料（-TAB 結尾）不查供應商 / 最近採購 / 單價 / 在途，改查客供倉庫庫存。
    """
    out: Dict[str, Any] = {
        "products": {}, "last_po": {}, "suppliers": {}, "on_order": {}, "warnings": [],
        "tab_stock": {}, "tab_stock_error": "", "tab_ware_ids": tab_ware_ids(),
    }
    if not parts:
        return out
    purchasable = [p for p in parts if not erp_purchase.customer_supplied_reason(p)]
    try:
        with erp_purchase._source_session() as conn:
            out["products"] = _lookup_products(conn, parts)
            out["last_po"] = _lookup_last_po(conn, purchasable)
            ids = {p["major_supplier"] for k, p in out["products"].items() if p["major_supplier"] and k in purchasable}
            ids |= {p["supplier_id"] for p in out["last_po"].values() if p["supplier_id"]}
            out["suppliers"] = _lookup_suppliers(conn, sorted(ids))
    except Exception as exc:
        logger.warning("缺料採購：ERP 供應商 / 單價查詢失敗：%s", type(exc).__name__)
        out["warnings"].append(
            f"正航查詢失敗，供應商與單價需手動填寫；客供料僅依料號 -TAB 結尾判斷（{erp_purchase._safe_message(exc)}）"
        )
    try:
        max_overdue = low_stock.get_config()["on_order_max_overdue_days"]
        with low_stock._erp_session() as conn:
            out["on_order"] = low_stock._query_on_order(conn, purchasable, today, max_overdue)
    except Exception as exc:
        logger.warning("缺料採購：在途量查詢失敗：%s", type(exc).__name__)
        out["warnings"].append(f"在途量查詢失敗，已當作 0（{erp_purchase._safe_message(exc)}）")
    cs_parts = [p for p in parts if p not in purchasable]
    if cs_parts:
        try:
            with low_stock._erp_session() as conn:
                out["tab_stock"] = _query_tab_stock(conn, cs_parts, out["tab_ware_ids"])
        except Exception as exc:
            logger.warning("缺料採購：客供料庫存查詢失敗：%s", type(exc).__name__)
            out["tab_stock_error"] = f"客供料倉庫（{'、'.join(out['tab_ware_ids'])}）庫存查詢失敗（{erp_purchase._safe_message(exc)}）"
            out["warnings"].append(out["tab_stock_error"])
    return out


# ── 缺料清單 ─────────────────────────────────────────────────────────────────

def _postprocess_entry(
    link: Dict[str, Any], lookups: Dict[str, Any], pp_dates: Optional[Dict[str, Any]], listed: List[str]
) -> Dict[str, Any]:
    """鈞洋件的後段加工資訊：加工件的品名 / 供應商（主檔 > 最近採購）/ 單價 / 預交日。"""
    part = link["process_part"]
    product = lookups["products"].get(part, {})
    last = lookups["last_po"].get(part, {})
    supplier_id, source = resolve_supplier(
        product.get("major_supplier", ""), last.get("supplier_id", ""), lookups["suppliers"]
    )
    due = pp_dates["process"] if pp_dates else None
    return {
        "link_id": link["id"],
        "process_part": part,
        "ratio": link["ratio"],
        "description": product.get("name", ""),
        "category": "backend",
        "supplier_id": supplier_id,
        "supplier_name": lookups["suppliers"].get(supplier_id, ""),
        "supplier_source": source,
        "price": float(last.get("price") or 0),
        "last_bill_no": last.get("bill_no", ""),
        "pre_in_date": due["date"].isoformat() if due else "",
        "original_pre_in_date": pp_dates["process_raw"].isoformat() if pp_dates else "",
        "due_shift_reason": due["reason"] if due else "",
        "in_list": part in listed,
    }


def _order_summary(order: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "id": order.get("id"),
        "code": order.get("code") or "",
        "model": order.get("model") or "",
        "po_number": str(order.get("po_number") or ""),
        "ship_date": str(order.get("delivery_date") or order.get("ship_date") or ""),
        "status": order.get("status") or "",
    }


def _aggregate(
    groups: List[Dict[str, Any]], conversions: Optional[Dict[str, str]] = None
) -> Dict[str, Dict[str, Any]]:
    """依正規化料號彙整需求；earliest 取最早出貨日（空日期排最後，同日取批次順序在前者）。

    conversions 為生效中的轉換料 {A: B}：A 的需求併入 B（A 不再單獨出現）。
    """
    parts: Dict[str, Dict[str, Any]] = {}
    for group in groups:
        for item in group.get("items") or []:
            key = part_conversion.resolve(str(item.get("part") or ""), conversions or {})
            qty = float(item.get("need_qty") or 0)
            if not key or qty <= 0:
                continue
            entry = parts.setdefault(key, {"desc": "", "need": 0.0, "orders": []})
            entry["need"] += qty
            entry["desc"] = entry["desc"] or str(item.get("desc") or "")
            entry["orders"].append({
                "order_id": group.get("order_id"),
                "code": group.get("batch_code") or "",
                "model": group.get("model") or "",
                "po_number": group.get("po_number") or "",
                "ship_date": group.get("ship_date") or "",
                "qty": qty,
            })
    for entry in parts.values():
        entry["earliest"] = min(
            entry["orders"],
            key=lambda o: (parse_ship_date(o["ship_date"]) or date.max),
        )
    return parts


def _dispatch_positions(
    groups: List[Dict[str, Any]], conversions: Dict[str, str]
) -> Dict[str, int]:
    """依發料單順序記錄轉換後料號第一次出現的位置。"""
    positions: Dict[str, int] = {}
    for group in groups:
        for item in group.get("items") or []:
            key = part_conversion.resolve(str(item.get("part") or ""), conversions)
            qty = float(item.get("need_qty") or 0)
            if not key or qty <= 0:
                continue
            if key not in positions:
                positions[key] = len(positions)
    return positions


def build_shortage_list(order_ids: List[int]) -> Dict[str, Any]:
    from ..routers import dispatch as dispatch_router  # 延遲載入避免循環相依

    today = local_now().date()
    groups = dispatch_router.build_dispatch_groups(order_ids, {})
    conversions = part_conversion.active_map()
    sources = part_conversion.sources_by_target(conversions)
    aggregated = _aggregate(groups, conversions)
    positions = _dispatch_positions(groups, conversions)
    # R-D1：客供料（-TAB 結尾）不列入缺料清單（一鍵調撥 002 另行處理）
    keys = sorted(k for k in aggregated if not erp_purchase.customer_supplied_reason(k))

    st_stock, st_added = _st_stock_for(order_ids)
    links = db.active_postprocess_links(keys)
    process_extra = sorted({l["process_part"] for ls in links.values() for l in ls} - set(keys))
    lookups = _erp_lookups(sorted(set(keys) | set(process_extra)), today)
    overrides = db.get_part_purchase_categories(keys)
    moq_info = moq_service.lookup_moq(keys)
    pending_pack = _compute_pending_with_offsets(order_ids, keys, conversions, sources, today=today)
    pending_result = pending_pack["pending_result"]
    pending_parts = pending_result["parts"]
    offsets_by_part = pending_pack["offsets"]

    parts_out: List[Dict[str, Any]] = []
    for key in keys:
        entry = aggregated[key]
        product = lookups["products"].get(key, {})
        last = lookups["last_po"].get(key, {})
        supplier_id, source = resolve_supplier(
            product.get("major_supplier", ""), last.get("supplier_id", ""), lookups["suppliers"]
        )
        description = product.get("name") or entry["desc"]
        category_source = "manual" if key in overrides else "auto"
        category = overrides.get(key) or classify_part(key, entry["desc"] or description)
        # 轉換料：B 的有效庫存 = B + 併入的 A（A 可為負），與 A→B 之後 A 的需求一併計算
        st, st_own, merged_from = part_conversion.effective_stock(key, st_stock, sources)
        open_qty, open_date = lookups["on_order"].get(key, (0.0, ""))
        # 待調撥：截止批次之後網站已扣、正航還沒 001→015 調撥的量（超轉只顯示，不影響缺料）；
        # 有效待調撥再扣除替前批買、還在途的量（12/16 Andy），料還沒到的批次不算佔用 ST
        pend = pending_parts.get(key) or st_pending_transfer.net_pending(0, 0)
        off = offsets_by_part.get(key) or _empty_pending_offset(pend["pending"])
        pend_effective = off["effective"]
        # 缺 = max(0, 需求 + 有效待調撥 − ST)；ST 已加回勾選訂單同步後網站已扣的量；需求本身不扣在途（R-E11）
        shortage = float(summarize_requested_supply(entry["need"] + pend_effective, st)["purchase_needed_qty"])

        ship = parse_ship_date(entry["earliest"]["ship_date"])
        raw_dates = {c: pre_in_date_for(c, ship) if ship else None for c in CATEGORY_LABELS}
        link_list = links.get(key, [])
        pp_dates = postprocess.linked_dates(ship, today) if link_list else None
        if pp_dates:  # 鈞洋件：預交日 = 加工件預交日 - 4 天
            raw_dates["backend"] = pp_dates["base_raw"]
        shifted = {c: tw_holidays.shift_due_date(d, today) if d else None for c, d in raw_dates.items()}
        dates = {c: v["date"].isoformat() if v else "" for c, v in shifted.items()}
        original_dates = {c: d.isoformat() if d else "" for c, d in raw_dates.items()}
        adjusted = {c: bool(d and d < today) for c, d in raw_dates.items()}
        shift_reasons = {c: v["reason"] if v else "" for c, v in shifted.items()}
        postprocess_out = [
            _postprocess_entry(link, lookups, pp_dates, keys) for link in link_list
        ]
        # 預設採購量 = 缺往上取整到 MOQ 的倍數（R-E2：ceil(缺 / MOQ) × MOQ；缺 0 就是 0），不會再多；
        # 多於缺的部分照實標成「MOQ 進位」（overage_reason=moq）
        info = moq_info.get(key)
        qty_fields = moq_service.moq_fields(shortage, info, (info or {}).get("moq") or 0)
        suggested = qty_fields["suggested_qty"]
        over = overage_breakdown(suggested, qty_fields["need_qty"], suggested)
        parts_out.append({
            "part_number": key,
            "dispatch_seq": positions.get(key),
            "description": description,
            "category": category,
            "category_source": category_source,
            "supplier_id": supplier_id,
            "supplier_name": lookups["suppliers"].get(supplier_id, ""),
            "supplier_source": source,
            "need": entry["need"],
            "st": st,
            "st_own": st_own,
            "st_added_back": sum(st_added.get(p, 0.0) for p in [key, *sources.get(key, [])]),
            "merged_from": merged_from,
            "pending_transfer": pend["pending"],
            "pending_offset_on_order": off["offset"],
            "pending_transfer_effective": pend_effective,
            "pending_offsets": off["offsets"],
            "pending_deducted": pend["deducted"],
            "pending_transferred": pend["transferred"],
            "over_transfer": pend["over"],
            "on_order": float(open_qty or 0),
            "on_order_date": open_date,
            "shortage": shortage,
            "needs_purchase": shortage > 0,
            **qty_fields,
            **over,
            "allocations": allocate_purchase_to_orders(
                entry["orders"], st, suggested, pend_effective, suggested - qty_fields["need_qty"]
            ),
            "price": float(last.get("price") or 0),
            "last_bill_no": last.get("bill_no", ""),
            "last_bill_date": last.get("bill_date", ""),
            "pre_in_dates": dates,
            "pre_in_date": dates[category],
            "original_pre_in_date": original_dates[category],
            "date_adjusted": adjusted[category],
            "original_pre_in_dates": original_dates,
            "dates_adjusted": adjusted,
            "due_shift_reason": shift_reasons[category],
            "due_shift_reasons": shift_reasons,
            "postprocess": postprocess_out,
            "earliest_order": {k: entry["earliest"][k] for k in ("order_id", "code", "model", "po_number", "ship_date")},
            "orders": entry["orders"],
        })
    def position_key(p: Dict[str, Any]) -> tuple:
        seq = p["dispatch_seq"]
        return (0 if seq is not None else 1, seq or 0, p["part_number"])

    parts_out.sort(key=lambda p: (p["supplier_id"], *position_key(p)))
    _already_ordered(parts_out)

    orders = [o for o in (db.get_order(int(i)) for i in dict.fromkeys(order_ids)) if o]
    warnings = list(lookups["warnings"]) + list(pending_pack["warnings"])
    if not parts_out:
        warnings.append("選取的訂單沒有補料 / 缺料內容")
    return {
        "config": erp_purchase.get_config(),
        "today": today.isoformat(),
        "orders": [_order_summary(o) for o in orders],
        "parts": parts_out,
        "customer_supplied": [],
        "customer_supplied_zero_count": 0,
        "pending_transfer": pending_result["info"],
        "warnings": warnings,
    }


# ── 重複開單保護 ─────────────────────────────────────────────────────────────

def settle_lost() -> List[Dict[str, Any]]:
    """先查清之前斷線的採購單，回傳其中查出已寫入的紀錄（使用者還沒看過，要重新確認重複開單）。"""
    return erp_purchase.settle_pending(erp_purchase.get_target(SHORTAGE_KIND))


def find_group_duplicates(
    groups: List[Dict[str, Any]], lost: Iterable[Dict[str, Any]] = ()
) -> List[Dict[str, Any]]:
    """各供應商組中，本站（同一寫入公司）已開過採購單的明細；不寫入任何東西。
    格式錯誤的組略過（寫入時 create_po 會各自回報錯誤）。"""
    target = erp_purchase.get_target(SHORTAGE_KIND)
    found: List[Dict[str, Any]] = []
    for group in groups:
        try:
            req = erp_purchase.normalize_request(group)
        except erp_purchase.PoValidationError:
            continue
        found.extend(po_duplicates.find_duplicates(req, target, lost=lost))
    return found


def _already_ordered(parts_out: List[Dict[str, Any]]) -> None:
    """替每個要買的料號加上 already_ordered（本站已開過的 PO，格式見 po_duplicates.find_matches）。
    正航已刪的單不算已開，另放 already_ordered_deleted（同格式，只供提示）。"""
    try:
        target = erp_purchase.get_target(SHORTAGE_KIND)
    except Exception:
        target = ""
    deleted: Dict[str, List[Dict[str, Any]]] = {}
    prior = po_duplicates.load_prior(target, [p["part_number"] for p in parts_out], deleted) if target else {}
    for p in parts_out:
        ids = [a["order_id"] for a in p["allocations"] if a.get("order_id")]
        p["already_ordered"] = po_duplicates.find_matches(
            prior.get(p["part_number"].upper(), []), ids, p["supplier_id"]
        ) if p["needs_purchase"] else []
        p["already_ordered_deleted"] = po_duplicates.find_matches(
            deleted.get(p["part_number"].upper(), []), ids, p["supplier_id"]
        ) if p["needs_purchase"] else []


# ── 建立多張採購單 ───────────────────────────────────────────────────────────

def token_key(token: str) -> str:
    return "shortage-po-token:" + token


def _group_token(token: str, index: int) -> str:
    """同一次送出的每張採購單各有自己的識別碼。"""
    return f"{token}#{index}" if token else ""


def check_many(groups: List[Dict[str, Any]], token: str) -> Dict[str, Any]:
    """送出後斷線時查證整批結果；groups 是送出時的內容。results 格式同 create_many。
    全部寫入回 written；有任何一張沒寫入回 not_written；還在寫回 running。正航查不到就丟 ErpError。"""
    if not token:
        raise erp_purchase.PoValidationError("缺少送出識別碼，無法查證")
    if po_duplicates.is_inflight(token_key(token)):
        return {"status": "running"}
    results: List[Dict[str, Any]] = []
    for index in range(MAX_GROUPS):
        rows = db.list_erp_attempts(erp_purchase.TABLE, _group_token(token, index))
        if po_duplicates.is_inflight(token_key(token)):
            return {"status": "running"}
        if not rows:
            continue
        row = erp_purchase.settle(rows[0]) if rows[0]["status"] == "pending" else rows[0]
        if row["status"] == "ok":
            results.append({**erp_purchase.written_summary(row), "supplier_id": row["supplier_id"], "ok": True})
        else:
            results.append(_failed(row["supplier_id"], row["error"], json.loads(row["lines_json"])))
    seen = Counter(  # 同供應商同料號可能依幣別分在兩張，所以要數筆數
        (r["supplier_id"].upper(), p) for r in results
        for p in (r["part_numbers"] if not r["ok"] else [l["part_number"].upper() for l in r["lines"]]))
    for group in groups:  # 還沒輪到就中斷的，沒有本機紀錄
        supplier_id = str(group.get("supplier_id") or "").strip()
        rest = []
        for line in group.get("lines") or []:
            key = (supplier_id.upper(), str(line.get("part_number") or "").strip().upper())
            if seen[key]:
                seen[key] -= 1
            else:
                rest.append(line)
        if rest:
            results.append(_failed(supplier_id, erp_outcome.NOT_WRITTEN, rest))
    return {"status": "written" if all(r["ok"] for r in results) else "not_written", "results": results}


def _failed(supplier_id: str, error: str, lines: List[Dict[str, Any]], currency: Optional[str] = None) -> Dict[str, Any]:
    return {"supplier_id": supplier_id, "ok": False, "error": error, "currency": currency,
            "part_numbers": [str(l.get("part_number") or "").strip().upper() for l in lines]}


def create_many(
    groups: List[Dict[str, Any]], actor: str = "web", client_ip: str = "", token: str = ""
) -> List[Dict[str, Any]]:
    """每個供應商一張，逐張呼叫 create_po（各自獨立 transaction）；單張失敗不中斷其他張。"""
    if len(groups) > MAX_GROUPS:
        raise erp_purchase.PoValidationError(f"一次最多建立 {MAX_GROUPS} 張採購單")
    results: List[Dict[str, Any]] = []
    for index, group in enumerate(groups):
        supplier_id = str(group.get("supplier_id") or "").strip()
        try:
            # 重複開單的確認已在 router 一次做完（整批要嘛全寫、要嘛都不寫），這裡不再逐張警告；防連點仍然有效
            r = erp_purchase.create_po(
                {**group, "confirm": True, "allow_duplicate": True, "client_token": _group_token(token, index)}, actor=actor, client_ip=client_ip,
                kind=SHORTAGE_KIND,
            )
            results.append({
                "supplier_id": supplier_id, "ok": True, "bill_no": r["bill_no"],
                "supplier": r["supplier"], "totals": r["totals"], "lines": r["lines"],
                "currency": r.get("currency"), "tax_mode": r.get("tax_mode"), "tax_label": r.get("tax_label"),
            })
        except Exception as exc:
            error = erp_purchase._safe_message(exc)
            results.append({**_failed(supplier_id, error, group.get("lines") or [], group.get("currency")),
                            "pending": erp_outcome.UNCERTAIN in error})  # commit 回應遺失：前端要接著查證
    ok_count = sum(1 for r in results if r["ok"])
    try:
        db.log_activity(
            "shortage_po_created",
            f"缺料採購：{len(results)} 張採購單，成功 {ok_count}、失敗 {len(results) - ok_count}",
        )
    except Exception:
        pass
    return results
