from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, HTTPException, Request
from fastapi.concurrency import run_in_threadpool

from .. import database as db
from ..models import ShortagePoCategoryRequest, ShortagePoCreateRequest, ShortagePoRequest, ShortagePoTransferCutoffRequest
from ..services import erp_purchase, po_duplicates, postprocess, shortage_purchase, st_pending_transfer
from ..services.erp_stock import ErpError
from .erp_purchase import ACTOR, _http_error

router = APIRouter(prefix="/shortage-po")

# POST 皆為 /api 下的非 GET，沿用 edit_auth middleware，不加入豁免名單。
LATEST_BATCH_WINDOW_SECONDS = 600


def _parse_ts(text: str):
    try:
        return datetime.fromisoformat(str(text))
    except ValueError:
        return None


def _latest_batch_ids(orders: list[dict]) -> list[int]:
    """最近一次「寫入主檔」那批：發料時間與最新一筆相差 10 分鐘內的訂單。"""
    stamped = [(o["id"], _parse_ts(o.get("dispatched_at"))) for o in orders]
    stamped = [(i, t) for i, t in stamped if t is not None]
    if not stamped:
        return []
    newest = max(t for _, t in stamped)
    return [
        i for i, t in stamped
        if abs((newest - t).total_seconds()) <= LATEST_BATCH_WINDOW_SECONDS
    ]


@router.get("/list")
def shortage_list(order_ids: str = ""):
    try:
        ids = [int(x) for x in order_ids.split(",") if x.strip()]
    except ValueError:
        raise HTTPException(400, "order_ids 格式不正確") from None
    if not ids:
        raise HTTPException(400, "請先選擇訂單")
    return shortage_purchase.build_shortage_list(ids)


@router.get("/config")
async def shortage_config():
    """缺料採購的寫入目標（ERP_SHORTAGE_PO_TARGET，沒設定同開採購單）；不含帳密。"""
    return await run_in_threadpool(erp_purchase.get_config, shortage_purchase.SHORTAGE_KIND)


@router.get("/orders")
async def shortage_orders():
    orders = await run_in_threadpool(db.list_dispatched_orders_for_purchase)
    return {"orders": orders, "latest_batch_ids": _latest_batch_ids(orders)}


@router.get("/transfer-cutoff")
async def transfer_cutoff():
    """待調撥的截止批次（該批次含以前視為已調撥完成）與可選批次清單（依批次順序）。"""
    return await run_in_threadpool(st_pending_transfer.config)


@router.post("/transfer-cutoff")
async def set_transfer_cutoff(req: ShortagePoTransferCutoffRequest):
    try:
        return await run_in_threadpool(st_pending_transfer.set_cutoff_setting, req.cutoff)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from None


@router.post("/category")
async def set_category(req: ShortagePoCategoryRequest):
    try:
        await run_in_threadpool(db.set_part_purchase_category, req.part_number, req.category, ACTOR)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from None
    return {"ok": True, "part_number": req.part_number.strip().upper(), "category": req.category}


@router.post("/preview")
async def shortage_preview(req: ShortagePoRequest):
    try:
        groups = await run_in_threadpool(
            shortage_purchase.prepare_groups, [g.dict() for g in req.groups], req.order_ids
        )
        # v2026.11.04.7：同供應商同時有美金 / 台幣料號 → 依幣別拆成多張
        groups = await run_in_threadpool(erp_purchase.split_by_currency, groups)
        results = await run_in_threadpool(erp_purchase.preview_many, groups, shortage_purchase.SHORTAGE_KIND)
        warning = await run_in_threadpool(postprocess.missing_postprocess_for_groups, groups)
    except ErpError as exc:
        raise _http_error(exc) from None
    # 預覽不擋：只附上警告，寫入時 create 會要求 confirm_missing_postprocess=true
    return {"results": results, "postprocess_warning": warning}


@router.post("/create")
async def shortage_create(req: ShortagePoCreateRequest, request: Request):
    if req.confirm is not True:
        raise HTTPException(400, "需確認後才會寫入正航（confirm=true）")
    ip = request.client.host if request.client else ""
    token = req.client_token.strip()[:80]
    key = shortage_purchase.token_key(token) if token else ""
    if key and not po_duplicates.claim(key):
        raise HTTPException(409, "這批採購單正在建立中，請勿重複送出")
    try:
        groups = await run_in_threadpool(
            shortage_purchase.prepare_groups, [g.dict() for g in req.groups], req.order_ids
        )
        # v2026.11.04.7：同供應商同時有美金 / 台幣料號 → 依幣別拆成多張
        groups = await run_in_threadpool(erp_purchase.split_by_currency, groups)
        if req.confirm_missing_postprocess is not True:
            missing = await run_in_threadpool(postprocess.missing_postprocess_for_groups, groups)
            if missing:  # 沒有寫入任何東西；前端確認後帶 confirm_missing_postprocess=true 重送
                return {"results": [], "postprocess_warning": missing}
        lost = await run_in_threadpool(shortage_purchase.settle_lost)
        if req.allow_duplicate is not True or lost:
            dups = await run_in_threadpool(shortage_purchase.find_group_duplicates, groups, lost)
            if dups:  # 沒有寫入任何東西；前端確認後帶 allow_duplicate=true 重送
                return {"results": [], "duplicate_warning": dups}
        results = await run_in_threadpool(shortage_purchase.create_many, groups, ACTOR, ip, token)
    except ErpError as exc:
        raise _http_error(exc) from None
    finally:
        if key:
            po_duplicates.release(key)
    return {"results": results}


@router.post("/check")
async def shortage_check(req: ShortagePoCreateRequest):
    """送出後斷線時查證這批採購單各有沒有寫進正航（不寫正航）；內容同 create。"""
    try:
        return await run_in_threadpool(
            shortage_purchase.check_many, [g.dict() for g in req.groups], req.client_token.strip()[:80]
        )
    except ErpError as exc:
        raise _http_error(exc) from None
