"""缺料採購的「待調撥」：網站已扣 ST（補料給庚霖）、但正航還沒做 001→015 調撥的量。

背景：寫入主檔時網站會扣本機 ST，但每小時從正航同步 ST 時會被正航 001 的數字覆蓋；
正航的 ST 只有在人員打調撥單（Flag 400，001 → 015 庚霖倉）時才會減少。所以
「已發料但還沒調撥」的料，正航 ST 看起來還在，缺料採購會少算。

規則（B1，v2026.11.04.9；截止批次自動判斷 v2026.11.11.7）：
- 截止批次：該批次（含）以前的都視為已調撥完成。自動 = 網站一鍵調撥紀錄（erp_transfers）中
  status='ok'、target_db 為正式公司（CHIComp03）的最大批次（依 batch_key 年/月/序排序，跨年正確）。
  對應不到已發料批次（或沒有紀錄）時，退回設定 shortage_transfer_cutoff_batch，並在 warnings 寫明。
  （一鍵調撥 batch_breakdown 仍用設定值，不在此次改動範圍。）
- 待調撥（每個料號）= 截止批次之後、已發料訂單的網站扣 ST 量（st_dispatch_consumptions，未退回）
  − 對應期間正航 001 → 015 的調撥量（015 → 001 退回的扣回來）。
  * 對應期間 = 「截止批次的料實際調撥的那天」之後（不含當天）。那天自動判斷：截止批次扣過的料號，
    在該批次首次發料日（含）以後，001→015 調撥單上出現最多料號的日期（同數取較晚）。
    找不到時改用截止批次首次發料日，並附警告。
  * 只算 ST 倉（ERP_ST_WARE_ID，預設 001）與庚霖倉（SHORTAGE_GL_WARE_ID，預設 015）之間；其他倉不算。
  * 網站扣量只算 ST 快照最後更新時間（st_inventory_loaded_at）以前的；之後的扣量本機 ST 已經扣過。
  * 本次勾選的訂單不算在待調撥（它們本身就是「需求」）。
- 淨值 < 0（調撥比扣的多）：待調撥當 0，多出來的顯示成「超轉」，只供參考。
- 轉換料：扣量與調撥的料號都先轉成最終料號（part_conversion.resolve）再加總。
- 批次排序：批次代碼「月-序」，年份由該批首次發料時間（沒有則建立時間）推估：
  取離那個時間最近的「該月」所在年份（例：3 月建立的 12-1 → 前一年 12 月；10 月發料的 1-2 → 隔年 1 月）。
一鍵調撥另依一般料 001／客供料 -TAB 002 → 015 分配，兩種料沿用相同 FIFO 與網站紀錄規則。
一鍵調撥的各批需求改用最新主檔該批批次碼欄數量（實際扣帳量，同批次多組三欄加總），料號範圍仍為發料扣過 ST 的料；
compute() 的待調撥維持用網站扣 ST 量。
erp_transfer_exclusions 清單內的調撥單號，結算日與調撥量都不算。
不會寫入正航，只用唯讀帳號查 comProdRec。
"""
from __future__ import annotations

import logging
import os
import re
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Optional, Tuple

from .. import database as db
from . import erp_stock, low_stock, part_conversion
from .erp_transfer_exclusions import exclusion_sql

logger = logging.getLogger(__name__)

SETTING_KEY = "shortage_transfer_cutoff_batch"
DEFAULT_CUTOFF = "10-3"
ACTIVE_STATUSES = ("dispatched", "completed")
IN_CHUNK = 200
_CODE_RE = re.compile(r"^(\d{1,2})-(\d+)$")


# ── 批次排序（純函式）────────────────────────────────────────────────────────

def parse_code(code: Any) -> Optional[Tuple[int, int]]:
    m = _CODE_RE.match(str(code or "").strip())
    if not m:
        return None
    month, seq = int(m.group(1)), int(m.group(2))
    return (month, seq) if 1 <= month <= 12 else None


def _parse_dt(value: Any) -> Optional[date]:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "")[:19]).date()
    except ValueError:
        try:
            return datetime.strptime(text[:10].replace("/", "-"), "%Y-%m-%d").date()
        except ValueError:
            return None


def batch_year(month: int, anchor: Optional[date]) -> int:
    """批次月份 + 參考日期 → 推估年份：取離參考日最近的那個月（各月以 15 日計）。"""
    if anchor is None:
        return 0
    best = None
    for year in (anchor.year - 1, anchor.year, anchor.year + 1):
        gap = abs((date(year, month, 15) - anchor).days)
        if best is None or gap < best[0]:
            best = (gap, year)
    return best[1]


def batch_key(code: Any, anchor: Optional[date]) -> Optional[Tuple[int, int, int]]:
    parsed = parse_code(code)
    if not parsed:
        return None
    return (batch_year(parsed[0], anchor), parsed[0], parsed[1])


def key_text(key: Tuple[int, int, int]) -> str:
    return f"{key[0]}/{key[1]}-{key[2]}"


def parse_setting(value: Any) -> Tuple[Optional[int], Optional[Tuple[int, int]]]:
    """'2026/10-3' → (2026, (10, 3))；'10-3' → (None, (10, 3))；格式錯誤 → (None, None)。"""
    text = str(value or "").strip()
    year = None
    if "/" in text:
        y, text = text.split("/", 1)
        if not y.strip().isdigit():
            return None, None
        year = int(y)
    return year, parse_code(text)


# ── 批次清單 ─────────────────────────────────────────────────────────────────

def _load_orders() -> List[Dict[str, Any]]:
    with db.get_conn() as conn:
        rows = conn.execute(
            f"""SELECT o.id, o.code, o.status, o.created_at,
                       COALESCE((SELECT MIN(ds.dispatched_at) FROM dispatch_sessions ds
                                 WHERE ds.order_id = o.id AND ds.rolled_back_at = ''), '') AS first_dispatched_at
                FROM orders o
                WHERE o.archived_at='' AND o.status IN ({','.join('?' * len(ACTIVE_STATUSES))})""",
            ACTIVE_STATUSES,
        ).fetchall()
    return [dict(r) for r in rows]


def list_batches(orders: Optional[List[Dict[str, Any]]] = None) -> List[Dict[str, Any]]:
    """已發料 / 已完成訂單的批次，依（推估年, 月, 序）排序。代碼不是「月-序」的不列。"""
    orders = _load_orders() if orders is None else orders
    batches: Dict[Tuple[int, int, int], Dict[str, Any]] = {}
    for o in orders:
        if o.get("archived_at"):
            continue
        anchor = _parse_dt(o.get("first_dispatched_at")) or _parse_dt(o.get("created_at"))
        key = batch_key(o.get("code"), anchor)
        if not key:
            continue
        b = batches.setdefault(key, {
            "key": key_text(key), "code": f"{key[1]}-{key[2]}", "year": key[0],
            "order_ids": [], "first_dispatched_at": "",
        })
        b["order_ids"].append(int(o["id"]))
        first = str(o.get("first_dispatched_at") or "")
        if first and (not b["first_dispatched_at"] or first < b["first_dispatched_at"]):
            b["first_dispatched_at"] = first
    ordered = [batches[k] for k in sorted(batches)]
    codes = [b["code"] for b in ordered]
    for b in ordered:
        d = _parse_dt(b["first_dispatched_at"])
        label = b["code"]
        if codes.count(b["code"]) > 1:
            label += f"（{b['year']}）"
        if d:
            label += f"　發料 {d.month:02d}/{d.day:02d}"
        b["label"] = label
        b["sort"] = [b["year"], *map(int, b["code"].split("-"))]
    return ordered


def resolve_cutoff(value: Any, batches: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """設定值 → 批次。沒寫年份時取同代碼中最新的一批（只看排序上的位置）。"""
    year, code = parse_setting(value)
    if not code:
        return None
    hits = [b for b in batches if b["sort"][1:] == list(code) and (year is None or b["year"] == year)]
    return hits[-1] if hits else None


def get_cutoff_setting() -> str:
    return str(db.get_setting(SETTING_KEY, "") or "").strip() or DEFAULT_CUTOFF


PROD_TARGET = "CHIComp03"
SOURCE_AUTO = "auto_erp_transfer"
SOURCE_FALLBACK = "setting_fallback"
_KEY_RE = re.compile(r"^(\d{4})/(\d{1,2})-(\d+)$")


def parse_key(value: Any) -> Optional[Tuple[int, int, int]]:
    """'2026/11-2' → (2026, 11, 2)；格式不符 → None。"""
    m = _KEY_RE.match(str(value or "").strip())
    if not m:
        return None
    year, month, seq = int(m.group(1)), int(m.group(2)), int(m.group(3))
    return (year, month, seq) if 1 <= month <= 12 else None


def last_transfer_record() -> Optional[Dict[str, Any]]:
    """正式公司最後一張成功的一鍵調撥紀錄（依 batch_key 排序取最大）；沒有 → None。"""
    best = None
    for rec in db.successful_erp_transfers(PROD_TARGET):
        key = parse_key(rec.get("batch_key"))
        if key and (best is None or key > best[0]):
            best = (key, rec)
    return best[1] if best else None


def effective_cutoff(batches: List[Dict[str, Any]]) -> Dict[str, Any]:
    """實際使用的截止批次：{batch, source, move_no, warnings}。batch 找不到為 None。"""
    rec = last_transfer_record()
    if not batches:
        return {"batch": None, "source": SOURCE_AUTO if rec else SOURCE_FALLBACK,
                "move_no": str((rec or {}).get("move_no") or ""), "warnings": []}
    if rec:
        hit = next((b for b in batches if b["key"] == rec["batch_key"]), None)
        if hit:
            return {"batch": hit, "source": SOURCE_AUTO, "move_no": str(rec.get("move_no") or ""), "warnings": []}
    setting = str(db.get_setting(SETTING_KEY, "") or "").strip()
    hit = resolve_cutoff(setting, batches) if setting else None
    if rec:
        why = f"最後一張成功調撥單批次 {rec['batch_key']}（{rec.get('move_no') or '無單號'}）對應不到已發料批次"
    else:
        why = "找不到成功的正式調撥單（公司 03）"
    tail = f"改用設定值 {setting}" if hit else (f"設定值「{setting}」也找不到" if setting else "也沒有設定值")
    return {"batch": hit, "source": SOURCE_FALLBACK, "move_no": "", "warnings": [f"待調撥：{why}，{tail}"]}


def source_text(cut: Dict[str, Any]) -> str:
    """畫面用來源說明。"""
    b = cut.get("batch")
    if cut.get("source") == SOURCE_AUTO and b:
        return f"自動：最後一張成功調撥單批次 {b['code']}（{cut.get('move_no') or '無單號'}）"
    return f"設定值 {b['code']}（自動判斷失敗）" if b else "找不到截止批次"


def set_cutoff_setting(value: str) -> Dict[str, Any]:
    batches = list_batches()
    hit = resolve_cutoff(value, batches)
    if not hit:
        raise ValueError(f"找不到批次「{value}」（需為已發料 / 已完成的批次，例如 10-3）")
    db.set_setting(SETTING_KEY, hit["key"])
    return config(batches)


def config(batches: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    batches = list_batches() if batches is None else batches
    value = str(db.get_setting(SETTING_KEY, "") or "").strip()
    cut = effective_cutoff(batches)
    hit = cut["batch"]
    return {
        "cutoff": hit["key"] if hit else value,
        "cutoff_code": hit["code"] if hit else value,
        "cutoff_found": bool(hit),
        "cutoff_source": cut["source"],
        "cutoff_move_no": cut["move_no"],
        "cutoff_source_text": source_text(cut),
        "warnings": cut["warnings"],
        "setting": value,
        "default": DEFAULT_CUTOFF,
        "batches": [{k: b[k] for k in ("key", "code", "year", "label", "first_dispatched_at")} for b in batches],
    }


# ── 網站扣量 / 正航調撥 ──────────────────────────────────────────────────────

def _consumptions(order_ids: List[int], loaded_at: str) -> List[Tuple[str, float]]:
    if not order_ids:
        return []
    out: List[Tuple[str, float]] = []
    with db.get_conn() as conn:
        for i in range(0, len(order_ids), 500):
            chunk = order_ids[i:i + 500]
            sql = (f"SELECT part_number, SUM(used_qty) AS qty FROM st_dispatch_consumptions "
                   f"WHERE rolled_back_at = '' AND order_id IN ({','.join('?' * len(chunk))})")
            params: List[Any] = list(chunk)
            if loaded_at:
                sql += " AND consumed_at <= ?"
                params.append(loaded_at)
            rows = conn.execute(sql + " GROUP BY part_number", params).fetchall()
            out.extend((str(r["part_number"] or ""), float(r["qty"] or 0)) for r in rows)
    return out


def deducted_since_load(order_ids: Iterable[int]) -> Dict[str, float]:
    """這些訂單在 ST 快照最後更新時間之後、網站已扣本機 ST 的量（未退回）。{料號大寫: 量}

    這段扣量已反映在本機 ST，還沒被正航同步蓋回；沒有快照時間時視為都已同步，回空。
    """
    ids = [int(i) for i in dict.fromkeys(order_ids) if i]
    loaded_at = str(db.get_setting("st_inventory_loaded_at", "") or "")
    if not ids or not loaded_at:
        return {}
    out: Dict[str, float] = {}
    with db.get_conn() as conn:
        for i in range(0, len(ids), 500):
            chunk = ids[i:i + 500]
            rows = conn.execute(
                f"SELECT part_number, SUM(used_qty) AS qty FROM st_dispatch_consumptions "
                f"WHERE rolled_back_at = '' AND consumed_at > ? AND order_id IN ({','.join('?' * len(chunk))}) "
                f"GROUP BY part_number",
                [loaded_at, *chunk],
            ).fetchall()
            for r in rows:
                part = str(r["part_number"] or "").strip().upper()
                if part:
                    out[part] = out.get(part, 0.0) + float(r["qty"] or 0)
    return out


def ware_ids() -> Tuple[str, str]:
    st = str(erp_stock.get_settings().get("ware_id") or "001").strip() or "001"
    gl = str(os.environ.get("SHORTAGE_GL_WARE_ID") or "015").strip() or "015"
    return st, gl


def _yyyymmdd(d: date) -> int:
    return int(d.strftime("%Y%m%d"))


def _from_yyyymmdd(v: Any) -> Optional[date]:
    try:
        return datetime.strptime(str(int(v)), "%Y%m%d").date()
    except (TypeError, ValueError):
        return None


def detect_settle_date(conn, parts: List[str], start: date, st: str, gl: str) -> Optional[date]:
    """截止批次的料「實際調撥的那天」：start（含）以後 001→015 調撥單上出現最多這些料號的日期（同數取較晚）。"""
    counts: Dict[int, set] = {}
    skip_sql, skip_bills = exclusion_sql()
    cur = conn.cursor()
    for i in range(0, len(parts), IN_CHUNK):
        chunk = parts[i:i + IN_CHUNK]
        cur.execute(
            "SELECT BillDate, ProdID FROM comProdRec WITH (NOLOCK) "
            "WHERE Flag = 400 AND WareOut = %s AND WareID = %s AND BillDate >= %s"
            f"{skip_sql} AND ProdID IN ({','.join(['%s'] * len(chunk))}) GROUP BY BillDate, ProdID",
            (st, gl, _yyyymmdd(start), *skip_bills, *chunk),
        )
        for bill_date, prod in cur.fetchall():
            counts.setdefault(int(bill_date), set()).add(str(prod or "").strip().upper())
    if not counts:
        return None
    best = max(counts, key=lambda d: (len(counts[d]), d))
    return _from_yyyymmdd(best)


def query_transfers(conn, after: date, st: str, gl: str) -> Dict[str, float]:
    """after（不含）以後的淨調撥：001→015 為正、015→001 退回為負。{正航料號大寫: 量}"""
    skip_sql, skip_bills = exclusion_sql()
    cur = conn.cursor()
    cur.execute(
        "SELECT ProdID, WareOut, SUM(Quantity) FROM comProdRec WITH (NOLOCK) "
        "WHERE Flag = 400 AND BillDate > %s "
        "AND ((WareOut = %s AND WareID = %s) OR (WareOut = %s AND WareID = %s))"
        f"{skip_sql} GROUP BY ProdID, WareOut",
        (_yyyymmdd(after), st, gl, gl, st, *skip_bills),
    )
    out: Dict[str, float] = {}
    for prod, ware_out, qty in cur.fetchall():
        part = str(prod or "").strip().upper()
        if not part:
            continue
        sign = 1.0 if str(ware_out or "").strip() == st else -1.0
        out[part] = out.get(part, 0.0) + sign * float(qty or 0)
    return out


def net_pending(deducted: float, transferred: float) -> Dict[str, float]:
    """純函式：淨值 = 扣量 − 調撥；負的不歸零而是記成超轉（待調撥當 0）。"""
    net = float(deducted or 0) - float(transferred or 0)
    return {
        "deducted": float(deducted or 0),
        "transferred": float(transferred or 0),
        "pending": max(0.0, net),
        "over": max(0.0, -net),
    }


def _split_pending_batches(
    after: List[Dict[str, Any]],
    exclude: set[int],
    loaded_at: str,
    settle: date,
    raw_transfers: Dict[str, float],
    conversions: Dict[str, str],
    parts: Dict[str, Dict[str, float]],
) -> Dict[str, List[Dict[str, Any]]]:
    """依 allocate_batches 批次順序拆出每料號的各待調撥批次明細。

    回傳 {最終料號: [{"key", "code", "order_ids", "pending"}, ...]}。
    """
    from . import erp_purchase as ep

    after_with_deductions: List[Dict[str, Any]] = []
    for b in after:
        active_ids = [int(i) for i in b["order_ids"] if int(i) not in exclude]
        after_with_deductions.append({
            **b,
            "active_order_ids": active_ids,
            "deductions": _consumptions(active_ids, loaded_at),
        })
    after_keys = {b["key"] for b in after_with_deductions}
    website = [
        {**rec, "_in_source": int(rec.get("move_date") or 0) > _yyyymmdd(settle)}
        for rec in db.successful_erp_transfers(PROD_TARGET)
        if rec.get("batch_key") in after_keys
    ]

    def _to_part_map(allocated: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
        by_part: Dict[str, List[Dict[str, Any]]] = {}
        for ab in allocated:
            for row in ab.get("rows") or []:
                pend = float(row.get("pending") or 0.0)
                if pend <= 1e-9:
                    continue
                by_part.setdefault(row["part"], []).append({
                    "key": ab["key"],
                    "code": ab["code"],
                    "order_ids": list(ab.get("active_order_ids") or []),
                    "pending": pend,
                })
        return by_part

    allocated = allocate_batches(after_with_deductions, raw_transfers, website, conversions)
    by_part = _to_part_map(allocated)
    # 若網站紀錄造成與 compute() 總待調撥不一致，退回純 FIFO（與 compute 淨量一致）
    if website and any(
        abs(sum(x["pending"] for x in by_part.get(p, [])) - float(info.get("pending") or 0.0)) > 1e-6
        for p, info in parts.items()
        if float(info.get("pending") or 0.0) > 1e-9 and not ep.customer_supplied_reason(p)
    ):
        allocated = allocate_batches(after_with_deductions, raw_transfers, [], conversions)
        by_part = _to_part_map(allocated)
    return by_part


def compute(
    exclude_order_ids: Iterable[int] = (),
    conversions: Optional[Dict[str, str]] = None,
    *,
    include_batches: bool = False,
) -> Dict[str, Any]:
    """回傳 {"parts": {最終料號: net_pending(...)}, "info": {...}, "warnings": [...]}。

    include_batches=True 時（僅缺料採購使用）另附 "batches_by_part"，不影響既有呼叫端（含低庫存）。
    失敗時 parts 為空（= 待調撥 0，跟舊版一樣）並附警告，不影響缺料清單產生。
    """
    conversions = part_conversion.active_map() if conversions is None else conversions
    exclude = {int(i) for i in exclude_order_ids if i}
    info: Dict[str, Any] = {"cutoff": "", "cutoff_code": "", "cutoff_source": "", "cutoff_move_no": "",
                            "cutoff_source_text": "", "settle_date": "", "settle_source": "",
                            "transfer_after": "", "batches": [], "order_count": 0, "st_loaded_at": "", "warnings": []}
    result: Dict[str, Any] = {"parts": {}, "info": info, "warnings": []}
    if include_batches:
        result["batches_by_part"] = {}
    batches = list_batches()
    cut = effective_cutoff(batches)
    cutoff = cut["batch"]
    info.update(cutoff_source=cut["source"], cutoff_move_no=cut["move_no"], cutoff_source_text=source_text(cut))
    if not cutoff:
        # 沒有任何扣 ST 紀錄時不需要截止批次，不提示
        if batches and _consumptions([i for b in batches for i in b["order_ids"]], ""):
            msgs = cut["warnings"] + ["待調撥：找不到截止批次，本次未計算待調撥"]
            info["warnings"].extend(msgs)
            result["warnings"].extend(msgs)
        return result
    info["warnings"].extend(cut["warnings"])
    result["warnings"].extend(cut["warnings"])
    info.update(cutoff=cutoff["key"], cutoff_code=cutoff["code"])
    idx = batches.index(cutoff)
    after = batches[idx + 1:]
    info["batches"] = [b["code"] for b in after]
    order_ids = [i for b in after for i in b["order_ids"] if i not in exclude]
    info["order_count"] = len(order_ids)
    loaded_at = str(db.get_setting("st_inventory_loaded_at", "") or "")
    info["st_loaded_at"] = loaded_at
    deducted: Dict[str, float] = {}
    for part, qty in _consumptions(order_ids, loaded_at):
        key = part_conversion.resolve(part, conversions)
        if key:
            deducted[key] = deducted.get(key, 0.0) + qty
    if not any(abs(v) > 1e-9 for v in deducted.values()):
        return result

    st, gl = ware_ids()
    start = _parse_dt(cutoff["first_dispatched_at"])
    cutoff_parts = sorted({p for p, _ in _consumptions(cutoff["order_ids"], "")})
    try:
        with low_stock._erp_session() as conn:
            settle = detect_settle_date(conn, cutoff_parts, start, st, gl) if (start and cutoff_parts) else None
            if settle:
                info["settle_source"] = "auto"
            else:
                settle = start or (date.today() - timedelta(days=1))
                info["settle_source"] = "fallback"
                result["warnings"].append(
                    f"待調撥：找不到 {cutoff['code']} 的調撥紀錄，改從 {settle.month:02d}/{settle.day:02d} 之後的調撥起算")
            raw_transfers = query_transfers(conn, settle, st, gl)
    except Exception as exc:
        logger.warning("待調撥：正航調撥查詢失敗：%s", type(exc).__name__)
        result["warnings"].append(f"待調撥：正航調撥查詢失敗，本次未計算待調撥（{type(exc).__name__}）")
        return result
    info["settle_date"] = settle.isoformat()
    info["transfer_after"] = settle.isoformat()
    transfers: Dict[str, float] = {}
    for part, qty in raw_transfers.items():
        key = part_conversion.resolve(part, conversions)
        transfers[key] = transfers.get(key, 0.0) + qty
    for key in set(deducted) | set(transfers):
        result["parts"][key] = net_pending(deducted.get(key, 0.0), transfers.get(key, 0.0))
    if include_batches:
        result["batches_by_part"] = _split_pending_batches(
            after, exclude, loaded_at, settle, raw_transfers, conversions, result["parts"],
        )
    return result


def allocate_batches(batches: List[Dict[str, Any]], transfers: Dict[str, float],
                     website: List[Dict[str, Any]], conversions: Dict[str, str], *,
                     tab_transfers: Dict[str, float] | None = None) -> List[Dict[str, Any]]:
    """正航量 FIFO；正式網站單已包含於正航量，先移除再按原批次扣除，避免重扣。"""
    import json
    from . import erp_purchase as ep
    remaining: Dict[str, float] = {}
    tab_parts = set()
    for source, is_tab in ((transfers, False), (tab_transfers or {}, True)):
        for part, qty in source.items():
            key = part_conversion.resolve(part, conversions)
            if bool(ep.customer_supplied_reason(part) or ep.customer_supplied_reason(key)) != is_tab:
                continue
            if is_tab:
                tab_parts.add(key)
            remaining[key] = remaining.get(key, 0) + qty
    own: Dict[str, Dict[str, float]] = {}
    batch_keys = {b['key'] for b in batches}
    for rec in website:
        for line in json.loads(rec['lines_json']):
            part = part_conversion.resolve(line['part'], conversions)
            qty = float(line['qty'])
            own.setdefault(rec['batch_key'], {})
            own[rec['batch_key']][part] = own[rec['batch_key']].get(part, 0) + qty
            if rec['target_db'] == 'CHIComp03' and rec.get('_in_source', True) and rec['batch_key'] in batch_keys:
                remaining[part] = remaining.get(part, 0) - qty
    out = []
    for batch in batches:
        deducted: Dict[str, float] = {}
        for part, qty in batch['deductions']:
            key = part_conversion.resolve(part, conversions)
            if ep.customer_supplied_reason(part) or ep.customer_supplied_reason(key):
                tab_parts.add(key)
            deducted[key] = deducted.get(key, 0) + qty
        rows = []
        for part, qty in sorted(deducted.items()):
            qty = max(0, qty - own.get(batch['key'], {}).get(part, 0))
            # 淨退回量為負時，先補回最早批次的待調撥，與 compute 的淨量一致。
            if remaining.get(part, 0) < 0:
                qty -= remaining[part]
                remaining[part] = 0
            used = min(qty, max(0, remaining.get(part, 0)))
            remaining[part] = remaining.get(part, 0) - used
            if qty > used:
                rows.append({'part': part, 'pending': qty - used, 'ware_out': '002' if part in tab_parts else '001'})
        out.append({k: v for k, v in batch.items() if k != 'deductions'} | {'rows': rows})
    return out


def _main_batch_usage() -> Dict[str, Dict[str, float]]:
    """一鍵調撥用：最新主檔各批次批次碼欄數量（實際扣帳量）；讀不到主檔就拒絕預覽。"""
    from pathlib import Path
    from .main_reader import read_batch_usage
    path = str(db.get_setting('main_file_path') or '').strip()
    if not path or not Path(path).is_file():
        raise ValueError('找不到主檔，無法依主檔用量計算調撥')
    return read_batch_usage(path)


def main_batch_models() -> Dict[str, List[str]]:
    """一鍵調撥顯示用：最新主檔各批次機種名稱；讀不到就回空，不影響預覽。"""
    try:
        from pathlib import Path
        from .main_reader import read_batch_models
        path = str(db.get_setting('main_file_path') or '').strip()
        return read_batch_models(path) if path and Path(path).is_file() else {}
    except Exception:
        return {}


def main_usage_deductions(consumed: List[Tuple[str, float]], usage: Dict[str, float],
                          conversions: Dict[str, str]) -> List[Tuple[str, float]]:
    """純函式：料號範圍沿用發料扣過 ST 的料，數量改用主檔該批用量（不用整包扣量）。

    以最終料號比對；主檔該批沒有用量的料不撥，主檔有用量但沒扣過 ST 的料也不加進來。
    """
    keys = {part_conversion.resolve(p, conversions) for p, qty in consumed if qty > 1e-9}
    return [(part, qty) for part, qty in sorted(usage.items())
            if qty > 1e-9 and part_conversion.resolve(part, conversions) in keys]


def batch_breakdown(target: str) -> Dict[str, Any]:
    """一鍵調撥使用，失敗即拒絕預覽；不改既有 compute 結果。"""
    conversions = part_conversion.active_map()
    batches = list_batches()
    cutoff = resolve_cutoff(get_cutoff_setting(), batches)
    if not cutoff:
        raise ValueError('找不到調撥截止批次，請重新選擇')
    loaded = str(db.get_setting('st_inventory_loaded_at', '') or '')
    start = _parse_dt(cutoff['first_dispatched_at'])
    if not start:
        raise ValueError('截止批次缺少首次發料日期')
    parts = sorted({p for p, _ in _consumptions(cutoff['order_ids'], '')})
    warnings = []
    usage = _main_batch_usage()
    with low_stock._erp_session() as conn:
        settle = detect_settle_date(conn, parts, start, '001', '015') if parts else None
        if not settle:
            settle = start
            warnings.append('找不到截止批次的調撥日，改從首次發料日之後起算')
        transfers = query_transfers(conn, settle, '001', '015')
        tab_transfers = query_transfers(conn, settle, '002', '015')
    after = [{**b, 'deductions': main_usage_deductions(_consumptions(b['order_ids'], loaded),
                                                     usage.get(b['code'], {}), conversions)}
             for b in batches[batches.index(cutoff)+1:]]
    website = db.successful_erp_transfers(target)
    if target != 'CHIComp03':
        website += db.successful_erp_transfers('CHIComp03')
    for rec in website:
        rec['_in_source'] = int(rec.get('move_date') or 0) > _yyyymmdd(settle)
    # 正式紀錄只用於消除 FIFO 重扣；測試公司只扣自身紀錄。
    return {'batches': allocate_batches(after, transfers, website, conversions, tab_transfers=tab_transfers), 'warnings': warnings}
