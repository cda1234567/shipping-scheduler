"""新增單據時，依 PO + 機種直接查既有資料帶出 PCB 等資訊（唯讀）。

只做直接查表，不做任何推測：
- 網站：既有訂單中機種相同（去空白、大小寫不分）的 orders.pcb 相異值（任何狀態、含已封存）
- 正航：S/C（TraBillMain / TraBillSub Flag 2）客戶 PO（Ref）相同或為「PO-xxx」，
  明細說明以機種開頭（下一個字不是英數字）的料號（ItemNo）
候選只有一個才自動帶入；沒有或有多個就留空，列出候選讓使用者自己選或自己打。
料號 -TAB 結尾（客供料）一律排除。正航未設定或查詢失敗時只用網站資料，不擋新增。
"""
from __future__ import annotations

from datetime import date

from .. import database as db
from . import erp_stock
from .customer_supplied import is_customer_supplied

SC_FLAG = 2

_ZH_SQL = (
    "SELECT m.BillNo, m.Ref, s.ItemNo, s.Description, s.Quantity, s.OnBoardDay "
    "FROM TraBillMain m JOIN TraBillSub s ON s.Flag = m.Flag AND s.BillNo = m.BillNo "
    f"WHERE m.Flag = {SC_FLAG} AND (m.Ref = %s OR m.Ref LIKE %s) AND UPPER(s.Description) LIKE %s "
    "ORDER BY m.BillNo, s.RowNo"
)


def _norm(value) -> str:
    return str(value or "").strip().upper()


def _is_tab(part) -> bool:
    return is_customer_supplied(part)


def _like_escape(text: str) -> str:
    """SQL Server LIKE 萬用字元跳脫。"""
    return text.replace("[", "[[]").replace("%", "[%]").replace("_", "[_]")


def _description_matches(description, model: str) -> bool:
    desc = str(description or "").upper()
    target = model.upper()
    if not desc.startswith(target):
        return False
    rest = desc[len(target):]
    return not rest or not rest[0].isalnum()


def _onboard_text(value) -> str:
    """OnBoardDay（YYYYMMDD 整數）轉 YYYY-MM-DD；0 或格式不對回空字串。"""
    try:
        number = int(value or 0)
        return date(number // 10000, number // 100 % 100, number % 100).isoformat()
    except (TypeError, ValueError):
        return ""


def _site_lookup(po: str, model: str) -> tuple[list[str], list[dict]]:
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT pcb FROM orders WHERE UPPER(TRIM(model)) = ? ORDER BY id", (_norm(model),)
        ).fetchall()
        dup_rows = conn.execute(
            "SELECT id, code, status, ship_date, order_qty FROM orders "
            "WHERE status != 'cancelled' AND UPPER(TRIM(po_number)) = ? AND UPPER(TRIM(model)) = ? ORDER BY id",
            (_norm(po), _norm(model)),
        ).fetchall() if po else []
    pcbs: list[str] = []
    seen: set[str] = set()
    for row in rows:
        pcb = str(row["pcb"] or "").strip()
        if pcb and not _is_tab(pcb) and _norm(pcb) not in seen:
            seen.add(_norm(pcb))
            pcbs.append(pcb)
    duplicates = [{key: row[key] for key in ("id", "code", "status", "ship_date", "order_qty")} for row in dup_rows]
    return pcbs, duplicates


def _zh_lookup(po: str, model: str) -> list[dict]:
    conn = erp_stock._connect(erp_stock.get_settings())
    try:
        cur = conn.cursor()
        cur.execute(_ZH_SQL, (po, _like_escape(po) + "-%", _like_escape(model.upper()) + "%"))
        rows = cur.fetchall()
    finally:
        try:
            conn.rollback()
        finally:
            conn.close()
    matches = []
    for bill_no, ref, item_no, description, qty, onboard in rows:
        item = str(item_no or "").strip()
        if not item or _is_tab(item) or not _description_matches(description, model):
            continue
        matches.append({
            "bill_no": str(bill_no or "").strip(),
            "ref": str(ref or "").strip(),
            "item_no": item,
            "description": str(description or "").strip(),
            "qty": float(qty or 0),
            "onboard_day": _onboard_text(onboard),
        })
    return matches


def lookup_order_defaults(po: str, model: str) -> dict:
    po = str(po or "").strip()
    model = str(model or "").strip()
    result = {"pcb": "", "pcb_source": "", "pcb_candidates": [], "zh": {"matches": []}, "duplicates": [], "notes": []}
    if not model:
        return result
    notes = result["notes"]
    site_pcbs, result["duplicates"] = _site_lookup(po, model)

    matches: list[dict] = []
    if po:
        try:
            matches = _zh_lookup(po, model)
        except erp_stock.ErpNotConfigured:
            notes.append("正航未設定連線，只用網站資料查詢。")
        except Exception as exc:
            message = str(exc) if isinstance(exc, erp_stock.ErpError) else f"正航查詢失敗：{type(exc).__name__}"
            notes.append(f"{message}；只用網站資料查詢，不影響新增。")
    result["zh"]["matches"] = matches

    zh_pcbs: list[str] = []
    for match in matches:
        if _norm(match["item_no"]) not in {_norm(p) for p in zh_pcbs}:
            zh_pcbs.append(match["item_no"])

    candidates: dict[str, dict] = {}
    for pcb in site_pcbs:
        candidates[_norm(pcb)] = {"pcb": pcb, "source": "site"}
    for pcb in zh_pcbs:
        if _norm(pcb) in candidates:
            candidates[_norm(pcb)]["source"] = "site+zhenghang"
        else:
            candidates[_norm(pcb)] = {"pcb": pcb, "source": "zhenghang"}
    result["pcb_candidates"] = list(candidates.values())

    if len(site_pcbs) == 1 and len(candidates) == 1:
        result["pcb"], result["pcb_source"] = site_pcbs[0], "site"
    elif not site_pcbs and len(zh_pcbs) == 1:
        result["pcb"], result["pcb_source"] = zh_pcbs[0], "zhenghang"
    elif candidates:
        notes.append("PCB 有多個不同的候選，系統不猜，請從下方候選點選或自行輸入。")
    else:
        notes.append("找不到這個機種的 PCB，請自行輸入。")

    if result["duplicates"]:
        notes.append(f"已有 {len(result['duplicates'])} 張相同 PO 與機種的單據（未取消），請確認不是重複新增。")
    return result
