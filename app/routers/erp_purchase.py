from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from fastapi.concurrency import run_in_threadpool

from ..models import (
    ErpOutcomeCheckRequest, ErpPoCreateRequest, ErpPoEditRequest, ErpPoRequest, ErpPoTermsRequest, ErpPoUpdateRequest,
)
from ..services import erp_po_print_info, erp_purchase, erp_purchase_edit, postprocess
from ..services.erp_stock import ErpError, ErpNotConfigured, ErpUnavailable

router = APIRouter(prefix="/erp/po")

# preview / create 都是 /api 下的 POST，沿用 edit_auth middleware，不加入豁免名單。
ACTOR = "web"


def _http_error(exc: Exception) -> HTTPException:
    message = erp_purchase._safe_message(exc)
    if isinstance(exc, erp_purchase.DuplicateSubmitError):
        return HTTPException(409, message)
    if isinstance(exc, erp_purchase.PoValidationError):
        return HTTPException(400, message)
    if isinstance(exc, (ErpNotConfigured, ErpUnavailable)):
        return HTTPException(503, message)
    return HTTPException(500, message)


@router.get("/config")
async def po_config():
    # 開新單（target / available / label / reason）與改舊單（edit_*）的寫入目標分開回報
    return {**erp_purchase.get_config(), **erp_purchase_edit.edit_config()}


@router.get("/suppliers")
async def po_suppliers(q: str = ""):
    try:
        rows = await run_in_threadpool(erp_purchase.search_suppliers, q)
    except ErpError as exc:
        raise _http_error(exc) from None
    return {"suppliers": rows}


@router.get("/parts")
async def po_parts(q: str = ""):
    """開採購單料號模糊搜尋（料號或品名部分符合，排除 -TAB 客供料）。唯讀。"""
    try:
        rows = await run_in_threadpool(erp_purchase.search_parts, q)
    except ErpError as exc:
        raise _http_error(exc) from None
    return {"parts": rows}


@router.get("/part-defaults")
async def po_part_defaults(part: str = ""):
    try:
        return await run_in_threadpool(erp_purchase.part_defaults, part)
    except ErpError as exc:
        raise _http_error(exc) from None


@router.get("/part-history")
async def po_part_history(part: str = ""):
    """料號過去採購紀錄（正航來源公司，唯讀）。"""
    try:
        return await run_in_threadpool(erp_purchase.part_history, part)
    except ErpError as exc:
        raise _http_error(exc) from None


@router.post("/terms")
async def po_terms(req: ErpPoTermsRequest):
    """預設幣別（每料號：最近一張該供應商採購單 USD → USD，否則台幣）與課稅別（正航供應商 TaxKind 0 應稅，非 0 免稅）。唯讀。"""
    try:
        return await run_in_threadpool(erp_purchase.resolve_terms, req.supplier_id, req.parts[:erp_purchase.MAX_LINES])
    except ErpError as exc:
        raise _http_error(exc) from None


@router.get("/tax-defaults")
async def po_tax_defaults(supplier_ids: str = ""):
    """多個供應商的預設課稅別（缺料採購畫面用；唯讀查正航 comCustTrade.TaxKind）。"""
    try:
        ids = [s for s in supplier_ids.split(",") if s.strip()]
        return {"suppliers": await run_in_threadpool(erp_purchase.resolve_terms_many, ids)}
    except ErpError as exc:
        raise _http_error(exc) from None


@router.post("/preview")
async def po_preview(req: ErpPoRequest):
    try:
        data = req.dict()
        result = await run_in_threadpool(erp_purchase.preview_po, data)
        result["postprocess_warning"] = await run_in_threadpool(postprocess.missing_postprocess, data["lines"])
        return result
    except ErpError as exc:
        raise _http_error(exc) from None


@router.post("/create")
async def po_create(req: ErpPoCreateRequest, request: Request):
    ip = request.client.host if request.client else ""
    try:
        if req.confirm and req.confirm_missing_postprocess is not True:
            missing = await run_in_threadpool(postprocess.missing_postprocess, req.dict()["lines"])
            if missing:  # 沒有寫入任何東西；前端確認後帶 confirm_missing_postprocess=true 重送
                return {"ok": False, "postprocess_warning": missing}
        return await run_in_threadpool(erp_purchase.create_po, req.dict(), ACTOR, ip)
    except erp_purchase.DuplicateWarning as exc:
        # 200 + duplicate_warning：沒有寫入任何東西，前端確認後帶 allow_duplicate=true 重送
        return {"ok": False, "duplicate_warning": exc.items}
    except ErpError as exc:
        raise _http_error(exc) from None
    except Exception as exc:  # 其他例外（已記錄 error 紀錄）統一回 500，不洩漏細節
        raise _http_error(exc) from None


@router.post("/check")
async def po_check(req: ErpOutcomeCheckRequest):
    """送出後斷線時查證這張採購單有沒有寫進正航（不寫正航）。"""
    try:
        return await run_in_threadpool(erp_purchase.check_po, req.client_token)
    except ErpError as exc:
        raise _http_error(exc) from None


@router.get("/history")
async def po_history(limit: int = 50):
    return {"orders": await run_in_threadpool(erp_purchase.list_history, max(1, min(int(limit), 200)))}


# ── 修改舊採購單（v2026.11.13.2）：搜尋 / 載入唯讀免登入；預覽 / 寫入是 POST，要編輯登入 ──

@router.get("/bills")
async def po_bills(q: str = "", company: str = ""):
    """舊採購單搜尋（單號 / 供應商 / 明細料號或品名部分符合，空白列最近的單，TOP 30，新的在前）。唯讀。"""
    try:
        return await run_in_threadpool(erp_purchase_edit.search_bills, q, company)
    except ErpError as exc:
        raise _http_error(exc) from None


@router.get("/bill")
async def po_bill(no: str = "", company: str = ""):
    """載入舊採購單表頭 + 全部明細（含原有 -TAB 列）與可否修改 / 寫入的原因。唯讀。"""
    try:
        return await run_in_threadpool(erp_purchase_edit.load_bill, no, company)
    except ErpError as exc:
        raise _http_error(exc) from None


@router.get("/print-info")
async def po_print_info(supplier: str = "", salesman: str = "", bill: str = "", parts: str = "", company: str = ""):
    """採購單列印補資料（廠商聯絡人 / 電話 / 傳真 / 付款方式、採購員姓名、明細單位），給 t357 產 PDF 用。唯讀。"""
    try:
        return await run_in_threadpool(erp_po_print_info.print_info, supplier, salesman, bill, parts, company)
    except ErpError as exc:
        raise _http_error(exc) from None


@router.post("/update/preview")
async def po_update_preview(req: ErpPoEditRequest):
    try:
        return await run_in_threadpool(erp_purchase_edit.preview_update, req.dict())
    except ErpError as exc:
        raise _http_error(exc) from None


@router.post("/update")
async def po_update(req: ErpPoUpdateRequest, request: Request):
    ip = request.client.host if request.client else ""
    try:
        return await run_in_threadpool(erp_purchase_edit.update_po, req.dict(), ACTOR, ip)
    except ErpError as exc:
        raise _http_error(exc) from None
    except Exception as exc:  # 其他例外統一回 500，不洩漏細節
        raise _http_error(exc) from None
