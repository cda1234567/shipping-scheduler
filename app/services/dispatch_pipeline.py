from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from fastapi import HTTPException

from .. import database as db
from .bom_quantity import build_effective_components
from .main_reader import read_moq
from .inventory_count_lock import main_file_write_unless_counting
from .main_reconcile import verify_main_write
from .merge_to_main import (
    merge_order_batches_to_main,
    merge_row_to_main,
    preview_order_batches,
    restore_main_from_backup_reference,
    validate_dispatch_backup_reference,
    save_dispatch_code_changes,
    read_dispatch_code_changes,
)
from .st_package_breakdowns import consume_st_package_breakdowns, restore_st_package_consumptions
from .shortage_rules import (
    filter_main_write_blocking_shortages,
    get_shortage_resulting_stock,
    is_ec_part,
    is_order_scoped_shortage_part,
)
from .merge_drafts import (
    _ensure_editable_bom_for_draft,
    rebuild_merge_drafts,
    restore_recent_committed_merge_drafts,
    serialized_draft_files,
)
from ..snapshot_sync import refresh_snapshot_from_main


def _safe_log_activity(action: str, detail: str = "") -> None:
    try:
        db.log_activity(action, detail)
    except Exception:
        pass


@dataclass
class DispatchContext:
    order: dict
    groups: list[dict]
    all_components: list[dict]
    decisions: dict[str, str] = field(default_factory=dict)
    supplements: dict[str, float] = field(default_factory=dict)
    draft: dict | None = None
    is_sample: bool = False

    @property
    def order_id(self) -> int:
        return int(self.order["id"])

    def to_preview_batch(self) -> dict:
        return {
            "order_id": self.order_id,
            "model": self.order.get("model", ""),
            "groups": self.groups,
            "supplements": dict(self.supplements),
            "decisions": dict(self.decisions),
            "is_sample": bool(self.is_sample),
            "insert_before_code": str(self.order.get("insert_before_code") or ""),
        }

    @classmethod
    def from_value(cls, value) -> "DispatchContext":
        if isinstance(value, cls):
            return value
        if isinstance(value, dict):
            return cls(
                order=dict(value.get("order") or {}),
                groups=list(value.get("groups") or []),
                all_components=list(value.get("all_components") or []),
                decisions=normalize_decisions(value.get("decisions")),
                supplements=normalize_supplements(value.get("supplements")),
                draft=dict(value.get("draft") or {}) or None,
                is_sample=bool(value.get("is_sample")),
            )
        raise TypeError("Unsupported dispatch context value")


@dataclass
class DispatchPlan:
    main_path: str
    contexts: list[DispatchContext]
    preview: dict
    use_drafts: bool = False
    supplement_allocations: dict[int, dict[str, float]] | None = None
    reset_stored: bool = False

    @property
    def order_ids(self) -> list[int]:
        return [context.order_id for context in self.contexts]

    @property
    def merged_parts(self) -> int:
        return int(self.preview.get("merged_parts") or 0)

    @property
    def shortages(self) -> list[dict]:
        return [dict(item) for item in (self.preview.get("shortages") or [])]

    @property
    def remaining_shortages(self) -> list[dict]:
        return [
            dict(item)
            for item in (self.preview.get("shortages") or [])
            if float(item.get("shortage_amount") or 0) > 0
        ]

    def to_preview_response(self) -> dict:
        scopes = self._build_preview_scopes()
        blocking_parts = {
            str(item.get("part_number") or "").strip().upper()
            for item in filter_main_write_blocking_shortages(self.shortages)
            if str(item.get("part_number") or "").strip()
        }
        return {
            "ok": True,
            "count": len(self.contexts),
            "merged_parts": self.merged_parts,
            "shortages": self.shortages,
            "scopes": scopes,
            # 舊版前端仍可能讀取此欄位；保留空陣列相容，但不再建立「共用料」區。
            "shared_parts": [],
            "blocking_count": len(blocking_parts),
        }

    def _build_preview_scopes(self) -> list[dict]:
        shortages_by_order: dict[int, list[dict]] = {}
        for item in self.shortages:
            try:
                order_id = int(item.get("order_id"))
            except (TypeError, ValueError):
                continue
            shortages_by_order.setdefault(order_id, []).append(self._normalize_preview_shortage(item))

        scopes: list[dict] = []
        for context in self.contexts:
            order = context.order or {}
            first_group = (context.groups or [{}])[0] or {}
            order_id = context.order_id
            scopes.append({
                "order_id": order_id,
                "batch_code": order.get("code") or first_group.get("batch_code", ""),
                "model": order.get("model", ""),
                "po_number": str(order.get("po_number") or first_group.get("po_number") or ""),
                "is_sample": bool(context.is_sample),
                "shortages": shortages_by_order.get(order_id, []),
            })
        return self._keep_first_shortage_per_part(scopes)

    def _normalize_preview_shortage(self, item: dict) -> dict:
        normalized = dict(item)
        if self.reset_stored and is_order_scoped_shortage_part(normalized.get("part_number", "")):
            # 這三類 IC 必須留在各自訂單，因此重算時只帶入該訂單自己的建議量。
            suggested = float(normalized.get("suggested_qty") or 0)
            if suggested > 0 and float(normalized.get("supplement_qty") or 0) <= 0:
                normalized["supplement_qty"] = suggested
                normalized["default_supplement"] = suggested
        normalized.setdefault("default_supplement", normalized.get("supplement_qty", 0))
        normalized.setdefault("lookahead_shortage_amount", normalized.get("shortage_amount", 0))
        normalized.setdefault("lookahead_suggested_qty", normalized.get("suggested_qty", 0))
        normalized.setdefault("lookahead_st_available_qty", normalized.get("st_available_qty", 0))
        normalized.setdefault("lookahead_purchase_needed_qty", normalized.get("purchase_needed_qty", 0))
        normalized.setdefault("lookahead_purchase_suggested_qty", normalized.get("purchase_suggested_qty", 0))
        normalized.setdefault("lookahead_needs_purchase", normalized.get("needs_purchase", False))
        normalized.setdefault("prev_qty_cs", normalized.get("prev_qty_cs", 0))
        normalized.setdefault("st_stock_qty", normalized.get("st_stock_qty", 0))
        normalized.setdefault("is_customer_material", bool(normalized.get("is_customer_material", False)))
        return normalized

    def _keep_first_shortage_per_part(self, scopes: list[dict]) -> list[dict]:
        """一般料依訂單順序只在第一次缺料處顯示一次。

        預覽引擎仍逐筆 running balance；這裡只收斂畫面列。第一筆會帶上
        後續整串的最大缺口與建議量，讓使用者在第一次缺料的機種一次補足。
        IC-STM / IC-XC2C32 / IC-M24 則維持訂單別，不參與此收斂。
        """
        rollups: dict[str, dict] = {}
        for scope in scopes:
            order_id = int(scope.get("order_id") or 0)
            for item in scope.get("shortages") or []:
                part = str(item.get("part_number") or "").strip().upper()
                if not part or is_order_scoped_shortage_part(part):
                    continue
                current = rollups.setdefault(part, {
                    "lookahead_shortage_amount": 0.0,
                    "lookahead_suggested_qty": 0.0,
                    "lookahead_st_available_qty": 0.0,
                    "lookahead_purchase_needed_qty": 0.0,
                    "lookahead_purchase_suggested_qty": 0.0,
                    "lookahead_needs_purchase": False,
                    "supplement_qty": 0.0,
                    "default_supplement": 0.0,
                    "order_ids": [],
                    "batch_codes": [],
                })
                current["supplement_qty"] = max(float(current.get("supplement_qty") or 0), float(item.get("supplement_qty") or 0))
                current["default_supplement"] = max(float(current.get("default_supplement") or 0), float(item.get("default_supplement") or item.get("supplement_qty") or 0))
                current["lookahead_shortage_amount"] = max(
                    float(current.get("lookahead_shortage_amount") or 0),
                    float(item.get("lookahead_shortage_amount") or item.get("shortage_amount") or 0),
                )
                current["lookahead_suggested_qty"] = max(
                    float(current.get("lookahead_suggested_qty") or 0),
                    float(item.get("lookahead_suggested_qty") or item.get("suggested_qty") or 0),
                )
                current["lookahead_st_available_qty"] = max(
                    float(current.get("lookahead_st_available_qty") or 0),
                    float(item.get("lookahead_st_available_qty") or item.get("st_available_qty") or 0),
                )
                current["lookahead_purchase_needed_qty"] = max(
                    float(current.get("lookahead_purchase_needed_qty") or 0),
                    float(item.get("lookahead_purchase_needed_qty") or item.get("purchase_needed_qty") or 0),
                )
                current["lookahead_purchase_suggested_qty"] = max(
                    float(current.get("lookahead_purchase_suggested_qty") or 0),
                    float(item.get("lookahead_purchase_suggested_qty") or item.get("purchase_suggested_qty") or 0),
                )
                current["lookahead_needs_purchase"] = bool(
                    current.get("lookahead_needs_purchase")
                    or item.get("lookahead_needs_purchase")
                    or item.get("needs_purchase")
                )
                if order_id and order_id not in current["order_ids"]:
                    current["order_ids"].append(order_id)
                batch_code = str(scope.get("batch_code") or item.get("batch_code") or "").strip()
                if batch_code and batch_code not in current["batch_codes"]:
                    current["batch_codes"].append(batch_code)

        supplement_owners = self._build_part_supplement_owners()
        scope_by_order = {
            int(scope.get("order_id") or 0): scope
            for scope in scopes
            if int(scope.get("order_id") or 0)
        }
        first_shortages: dict[str, dict] = {}
        for scope in scopes:
            for item in scope.get("shortages") or []:
                part = str(item.get("part_number") or "").strip().upper()
                if part and not is_order_scoped_shortage_part(part):
                    first_shortages.setdefault(part, dict(item))
        for scope in scopes:
            # 訂單專屬 IC 留在原機種；只有一般料會在下面重新收斂到第一次缺料。
            scope["shortages"] = [
                dict(item)
                for item in (scope.get("shortages") or [])
                if is_order_scoped_shortage_part(item.get("part_number", ""))
            ]

        # 若某張訂單的專屬 IC 已被補足，預覽引擎不再回傳 shortage；仍把保存的
        # 補料列放回原訂單，避免重算或改 MOQ 後手填欄位從畫面消失。
        for order_id, occurrences in self._build_order_scoped_supplement_owners().items():
            target_scope = scope_by_order.get(order_id)
            if target_scope is None:
                continue
            existing_parts = {
                str(item.get("part_number") or "").strip().upper()
                for item in target_scope.get("shortages") or []
            }
            for part, occurrence in occurrences.items():
                if part in existing_parts:
                    continue
                stored_qty = float(occurrence.get("supplement_qty") or 0)
                item = self._normalize_preview_shortage(dict(occurrence.get("item") or {}))
                item["supplement_qty"] = stored_qty
                item["default_supplement"] = stored_qty
                target_scope["shortages"].append(item)
                existing_parts.add(part)

        candidate_parts = list(rollups)
        for part, occurrence in supplement_owners.items():
            if part in rollups:
                continue
            if float(occurrence.get("supplement_qty") or 0) > 0 or occurrence.get("decision") == "Shortage":
                candidate_parts.append(part)

        for part in candidate_parts:
            rollup = rollups.get(part) or {}
            occurrence = supplement_owners.get(part) or {}
            first_shortage = first_shortages.get(part) or {}
            order_id = int(occurrence.get("order_id") or first_shortage.get("order_id") or 0)
            target_scope = scope_by_order.get(order_id)
            if target_scope is None:
                continue

            # 缺料資料提供 MOQ / ST 建議，第一個實際使用列提供要顯示的機種與扣帳數字。
            item = {**first_shortage, **dict(occurrence.get("item") or {})}
            for field in (
                "lookahead_shortage_amount",
                "lookahead_suggested_qty",
                "lookahead_st_available_qty",
                "lookahead_purchase_needed_qty",
                "lookahead_purchase_suggested_qty",
                "lookahead_needs_purchase",
                "order_ids",
                "batch_codes",
            ):
                item[field] = rollup.get(field, item.get(field))

            stored_qty = float(occurrence.get("supplement_qty") or rollup.get("supplement_qty") or item.get("supplement_qty") or 0)
            if self.reset_stored:
                # 重算只負責替「尚未輸入」的料帶建議量。只要本次畫面已送出補料，
                # 即使它剛好補足、預覽不再產生 shortage，也必須保留原輸入值。
                suggested = float(item.get("lookahead_suggested_qty") or 0)
                prefill_qty = stored_qty if stored_qty > 0 else suggested
                item["supplement_qty"] = prefill_qty
                item["default_supplement"] = prefill_qty
            else:
                item["supplement_qty"] = stored_qty
                item["default_supplement"] = stored_qty
            target_scope["shortages"].append(item)
        return scopes

    def _build_part_supplement_owners(self) -> dict[str, dict]:
        """找出每個料號目前保存補料／缺料決策的第一張訂單。"""
        occurrences: dict[str, dict] = {}
        for batch in self.preview.get("batches") or []:
            order_id = int(batch.get("order_id") or 0)
            context = next((item for item in self.contexts if item.order_id == order_id), None)
            order = context.order if context else {}
            for group in batch.get("groups") or []:
                for row in group.get("rows") or []:
                    part = str(row.get("part_number") or "").strip().upper()
                    row_supplement = float(row.get("supplement_qty") or 0)
                    row_decision = str(row.get("decision") or "None")
                    if (
                        not part
                        or is_order_scoped_shortage_part(part)
                        or (row_supplement <= 0 and row_decision != "Shortage")
                    ):
                        continue
                    occurrence = occurrences.get(part)
                    if occurrence is None:
                        current_stock = float(row.get("current_stock") or 0)
                        prev_qty_cs = float(row.get("prev_qty_cs") or 0)
                        needed = float(row.get("needed_qty_raw") or row.get("needed_qty") or 0)
                        occurrence = {
                            "order_id": order_id,
                            "supplement_qty": 0.0,
                            "decision": row_decision,
                            "item": {
                                "order_id": order_id,
                                "batch_code": str(group.get("batch_code") or order.get("code") or ""),
                                "po_number": str(group.get("po_number") or order.get("po_number") or ""),
                                "model": str(batch.get("model") or order.get("model") or ""),
                                "bom_model": str(group.get("bom_model") or ""),
                                "part_number": part,
                                "description": str(row.get("description") or ""),
                                "current_stock": current_stock,
                                "prev_qty_cs": prev_qty_cs,
                                "needed": needed,
                                "shortage_amount": float(row.get("shortage_amount") or 0),
                                "moq": float(row.get("moq") or 0),
                                "supplement_qty": row_supplement,
                                "decision": row_decision,
                                "resulting_stock": float(row.get("j_value") or 0),
                                "suggested_qty": 0.0,
                                "purchase_suggested_qty": 0.0,
                                "st_stock_qty": float(row.get("st_stock_qty") or 0),
                                "st_available_qty": 0.0,
                                "purchase_needed_qty": 0.0,
                                "needs_purchase": False,
                            },
                        }
                        occurrences[part] = occurrence
                    occurrence["supplement_qty"] += float(row.get("supplement_qty") or 0)
                    if row_decision == "Shortage":
                        occurrence["decision"] = "Shortage"
                        occurrence["item"]["decision"] = "Shortage"
        return occurrences

    def _build_order_scoped_supplement_owners(self) -> dict[int, dict[str, dict]]:
        """保留訂單專屬 IC 在各訂單目前保存的補料／缺料決策。"""
        occurrences: dict[int, dict[str, dict]] = {}
        context_by_order = {context.order_id: context for context in self.contexts}
        for batch in self.preview.get("batches") or []:
            order_id = int(batch.get("order_id") or 0)
            context = context_by_order.get(order_id)
            order = context.order if context else {}
            for group in batch.get("groups") or []:
                for row in group.get("rows") or []:
                    part = str(row.get("part_number") or "").strip().upper()
                    row_supplement = float(row.get("supplement_qty") or 0)
                    row_decision = str(row.get("decision") or "None")
                    if (
                        not is_order_scoped_shortage_part(part)
                        or (row_supplement <= 0 and row_decision != "Shortage")
                    ):
                        continue

                    by_part = occurrences.setdefault(order_id, {})
                    occurrence = by_part.get(part)
                    if occurrence is None:
                        current_stock = float(row.get("current_stock") or 0)
                        prev_qty_cs = float(row.get("prev_qty_cs") or 0)
                        needed = float(row.get("needed_qty_raw") or row.get("needed_qty") or 0)
                        occurrence = {
                            "supplement_qty": 0.0,
                            "decision": row_decision,
                            "item": {
                                "order_id": order_id,
                                "batch_code": str(group.get("batch_code") or order.get("code") or ""),
                                "po_number": str(group.get("po_number") or order.get("po_number") or ""),
                                "model": str(batch.get("model") or order.get("model") or ""),
                                "bom_model": str(group.get("bom_model") or ""),
                                "part_number": part,
                                "description": str(row.get("description") or ""),
                                "current_stock": current_stock,
                                "prev_qty_cs": prev_qty_cs,
                                "needed": needed,
                                "shortage_amount": float(row.get("shortage_amount") or 0),
                                "moq": float(row.get("moq") or 0),
                                "supplement_qty": row_supplement,
                                "decision": row_decision,
                                "resulting_stock": float(row.get("j_value") or 0),
                                "suggested_qty": 0.0,
                                "purchase_suggested_qty": 0.0,
                                "st_stock_qty": float(row.get("st_stock_qty") or 0),
                                "st_available_qty": 0.0,
                                "purchase_needed_qty": 0.0,
                                "needs_purchase": False,
                            },
                        }
                        by_part[part] = occurrence
                    occurrence["supplement_qty"] += row_supplement
                    if row_decision == "Shortage":
                        occurrence["decision"] = "Shortage"
                        occurrence["item"]["decision"] = "Shortage"
        return occurrences


@dataclass
class DispatchCommitResult:
    plan: DispatchPlan
    results: list[dict]
    committed_draft_ids: list[int] = field(default_factory=list)

    @property
    def count(self) -> int:
        return len(self.results)

    @property
    def merged_parts(self) -> int:
        return sum(int(item.get("merged_parts") or 0) for item in self.results)

    @property
    def order_ids(self) -> list[int]:
        return [int(item["order_id"]) for item in self.results]

    @property
    def shortages(self) -> list[dict]:
        return self.plan.remaining_shortages

    @property
    def reconcile(self) -> dict:
        mismatches: list[dict] = []
        checked_parts: set[str] = set()
        checked_count = 0
        saw_result = False
        for item in self.results:
            reconcile = item.get("reconcile") or {}
            if not reconcile:
                continue
            saw_result = True
            mismatches.extend(reconcile.get("mismatches") or [])
            for mismatch in reconcile.get("mismatches") or []:
                part = str(mismatch.get("part_number") or "").strip().upper()
                if part:
                    checked_parts.add(part)
            checked_count += int(reconcile.get("checked_parts") or 0)
        return {
            "ok": not mismatches,
            "checked_parts": len(checked_parts) if checked_parts else checked_count,
            "mismatches": mismatches,
        } if saw_result else {"ok": True, "checked_parts": 0, "mismatches": []}


def normalize_order_ids(order_ids: list[int] | None = None) -> list[int]:
    normalized_ids: list[int] = []
    for order_id in order_ids or []:
        try:
            normalized_ids.append(int(order_id))
        except (TypeError, ValueError):
            continue
    return list(dict.fromkeys(normalized_ids))


def normalize_decisions(decisions: dict[str, str] | None = None) -> dict[str, str]:
    normalized: dict[str, str] = {}
    for part, decision in (decisions or {}).items():
        key = str(part or "").strip().upper()
        if not key or not decision:
            continue
        normalized[key] = str(decision)
    return normalized


def normalize_supplements(supplements: dict[str, float] | None = None) -> dict[str, float]:
    normalized: dict[str, float] = {}
    for part, qty in (supplements or {}).items():
        key = str(part or "").strip().upper()
        try:
            amount = float(qty or 0)
        except (TypeError, ValueError):
            amount = 0.0
        if not key or amount <= 0:
            continue
        normalized[key] = amount
    return normalized


def normalize_supplements_preserve_keys(supplements: dict[str, float] | None = None) -> dict[str, float]:
    normalized: dict[str, float] = {}
    for part, qty in (supplements or {}).items():
        key = str(part or "").strip()
        try:
            amount = float(qty or 0)
        except (TypeError, ValueError):
            amount = 0.0
        if not key or amount <= 0:
            continue
        normalized[key] = amount
    return normalized


def normalize_order_decisions(order_decisions: dict | None = None) -> dict[int, dict[str, str]]:
    normalized: dict[int, dict[str, str]] = {}
    for raw_order_id, decisions in (order_decisions or {}).items():
        try:
            order_id = int(raw_order_id)
        except (TypeError, ValueError):
            continue
        normalized[order_id] = normalize_decisions(decisions or {})
    return normalized


def normalize_order_supplements(order_supplements: dict | None = None) -> dict[int, dict[str, float]]:
    normalized: dict[int, dict[str, float]] = {}
    for raw_order_id, supplements in (order_supplements or {}).items():
        try:
            order_id = int(raw_order_id)
        except (TypeError, ValueError):
            continue
        normalized[order_id] = normalize_supplements(supplements or {})
    return normalized


def normalize_supplement_updates(supplements: dict[str, float] | None = None) -> dict[str, float]:
    normalized: dict[str, float] = {}
    for part, qty in (supplements or {}).items():
        key = str(part or "").strip().upper()
        if not key:
            continue
        try:
            amount = float(qty or 0)
        except (TypeError, ValueError):
            amount = 0.0
        normalized[key] = amount
    return normalized


def normalize_order_supplement_updates(order_supplements: dict | None = None) -> dict[int, dict[str, float]]:
    normalized: dict[int, dict[str, float]] = {}
    for raw_order_id, supplements in (order_supplements or {}).items():
        try:
            order_id = int(raw_order_id)
        except (TypeError, ValueError):
            continue
        normalized[order_id] = normalize_supplement_updates(supplements or {})
    return normalized


def format_blocking_shortage_line(shortage: dict) -> str:
    part = str(shortage.get("part_number") or "").strip() or "未命名料號"
    try:
        shortage_amount = float(shortage.get("shortage_amount") or 0)
    except (TypeError, ValueError):
        shortage_amount = 0.0

    if is_ec_part(part):
        resulting_stock = get_shortage_resulting_stock(shortage)
        if resulting_stock is not None:
            return f"{part}: 寫入後結存 {resulting_stock:g}，EC 料不可為負數"
        return f"{part}: EC 料結存無法判定，暫時不能寫入主檔"

    if shortage_amount > 0:
        return f"{part}: 仍缺 {shortage_amount:g}"
    return f"{part}: 仍有缺料"


def build_main_write_block_message(shortages: list[dict]) -> str:
    lines: list[str] = []
    seen: set[str] = set()
    for item in shortages:
        part = str(item.get("part_number") or "").strip()
        if part and part in seen:
            continue
        if part:
            seen.add(part)
        lines.append(f"- {format_blocking_shortage_line(item)}")
        if len(lines) >= 6:
            break

    hidden_count = max(0, len(filter_main_write_blocking_shortages(shortages)) - len(lines))
    message = "以下料號仍不能寫入主檔，請先補料或調整決策："
    if lines:
        message += "\n" + "\n".join(lines)
    if hidden_count:
        message += f"\n- 另有 {hidden_count} 項未展開"
    return message


def ensure_main_write_allowed(shortages: list[dict]):
    blocking_shortages = filter_main_write_blocking_shortages(shortages)
    if blocking_shortages:
        raise HTTPException(400, build_main_write_block_message(blocking_shortages))


def require_existing_main_path(main_path: str | None = None) -> str:
    resolved = str(main_path or db.get_setting("main_file_path") or "").strip()
    if not resolved or not Path(resolved).exists():
        raise HTTPException(400, "請先上傳主檔")
    return resolved


def _sync_bom_for_dispatch(raw_bom: dict, *, sync_components: bool = True) -> dict:
    if not raw_bom.get("filepath") or not sync_components:
        return dict(raw_bom)
    try:
        return _ensure_editable_bom_for_draft(raw_bom)
    except Exception:
        return raw_bom


def prepare_dispatch_context(
    order_id: int,
    main_path: str,
    *,
    sync_bom_files: bool = True,
) -> tuple[dict, list[dict], list[dict]]:
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")
    if order["status"] not in ("pending", "merged"):
        raise HTTPException(400, f"訂單狀態為 {order['status']}，無法發料")
    if not main_path or not Path(main_path).exists():
        raise HTTPException(400, "請先上傳主檔")

    model_key = (order.get("model") or "").upper()
    bom_files = db.get_bom_files_by_models([model_key])
    if not bom_files:
        raise HTTPException(400, f"機種 {order.get('model')} 沒有對應的 BOM")

    label = order.get("code") or order.get("model") or str(order_id)
    po_number = str(order.get("po_number", ""))
    substitution_rules = [
        rule
        for rule in db.list_bom_substitution_rules(active_only=True)
        if str(rule.get("model") or "").strip().upper() in {"*", model_key}
    ]
    substitution_allocations = db.get_order_substitution_allocations([order_id]).get(order_id, {})

    groups = []
    all_components = []
    for raw_bom in bom_files:
        bf = _sync_bom_for_dispatch(raw_bom, sync_components=sync_bom_files)
        comps = build_effective_components(
            db.get_bom_components(bf["id"]),
            schedule_order_qty=order.get("order_qty"),
            bom_order_qty=bf.get("order_qty"),
        )
        groups.append({
            "batch_code": label,
            "po_number": po_number,
            "bom_model": bf["model"],
            "components": comps,
            "substitution_rules": substitution_rules,
            "substitution_allocations": substitution_allocations,
        })
        all_components.extend(comps)

    if not all_components:
        raise HTTPException(400, f"機種 {order.get('model')} 沒有 BOM 零件資料")

    return order, groups, all_components


def get_effective_moq(main_path: str) -> dict[str, float]:
    live_moq = read_moq(main_path) if main_path and Path(main_path).exists() else {}
    snapshot = db.get_snapshot()
    if snapshot:
        snapshot_moq = {part: float((row or {}).get("moq") or 0) for part, row in snapshot.items()}
        live_moq.update(snapshot_moq)
    return live_moq


def current_main_signature(main_path: str) -> str:
    return str(Path(main_path).stat().st_mtime_ns)


def load_active_merge_draft_context(draft_id: int, main_path: str) -> DispatchContext:
    draft = db.get_merge_draft(draft_id)
    if not draft or draft.get("status") != "active":
        raise HTTPException(404, "找不到可提交的副檔草稿")

    resolved_main_path = db.resolve_managed_path(str(main_path or "").strip(), "main_file_path")
    draft_main_path = db.resolve_managed_path(str(draft.get("main_file_path") or "").strip(), "main_file_path")
    if draft_main_path and Path(draft_main_path) != Path(resolved_main_path):
        raise HTTPException(400, "主檔路徑已變更，請重新整理副檔後再提交")

    if str(draft.get("main_file_mtime_ns") or "") != current_main_signature(resolved_main_path):
        raise HTTPException(400, "主檔內容已變更，請先重新整理副檔")

    order_id = int(draft["order_id"])
    order, groups, all_components = prepare_dispatch_context(order_id, resolved_main_path)
    return DispatchContext(
        draft=draft,
        order=order,
        groups=groups,
        all_components=all_components,
        decisions=normalize_decisions(db.get_order_decisions([order_id]).get(order_id, {})),
        supplements=normalize_supplements((db.get_order_supplements([order_id]).get(order_id) or {})),
    )


def build_context_supplement_allocations(contexts: list[DispatchContext]) -> dict[int, dict[str, float]]:
    allocations: dict[int, dict[str, float]] = {}
    for context in contexts:
        item = DispatchContext.from_value(context)
        allocations[item.order_id] = dict(item.supplements)
    return allocations


def build_dispatch_plan(
    main_path: str,
    contexts: list[DispatchContext],
    *,
    preview_builder: Callable = preview_order_batches,
    moq_map: dict[str, float] | None = None,
    st_inventory_stock: dict[str, float] | None = None,
    use_drafts: bool = False,
    supplement_allocations: dict[int, dict[str, float]] | None = None,
) -> DispatchPlan:
    normalized_contexts = [DispatchContext.from_value(item) for item in contexts]
    preview = preview_builder(
        main_path,
        [context.to_preview_batch() for context in normalized_contexts],
        {},
        moq_map=moq_map or {},
        st_inventory_stock=st_inventory_stock or {},
    )
    return DispatchPlan(
        main_path=main_path,
        contexts=normalized_contexts,
        preview=preview,
        use_drafts=use_drafts,
        supplement_allocations=supplement_allocations,
    )


def execute_dispatch_context(
    context: DispatchContext,
    main_path: str,
    *,
    merge_executor: Callable = merge_row_to_main,
    backup_dir: str,
) -> dict:
    item = DispatchContext.from_value(context)
    if item.order.get("insert_before_code"):
        batch_result = merge_order_batches_to_main(
            main_path, [item.to_preview_batch()], backup_dir=backup_dir,
        )
        return finalize_dispatch_context(item, main_path, batch_result["order_results"][0])
    result = merge_executor(
        main_path=main_path,
        groups=item.groups,
        decisions=item.decisions,
        supplements=item.supplements,
        is_sample=item.is_sample,
        backup_dir=backup_dir,
    )

    return finalize_dispatch_context(item, main_path, result)


def _verify_dispatch_result(main_path: str, plan_rows: list[dict], order: dict | None = None) -> dict:
    reconcile = {"ok": True, "checked_parts": 0, "mismatches": []}
    if plan_rows:
        try:
            reconcile = verify_main_write(main_path, plan_rows)
            if not reconcile.get("ok", True):
                order = order or {}
                _safe_log_activity(
                    "reconcile_mismatch",
                    f"訂單 {order.get('po_number', '')} ({order.get('model', '')}) 寫入後核對發現 "
                    f"{len(reconcile.get('mismatches') or [])} 筆數字不一致",
                )
        except Exception as exc:
            reconcile = {
                "ok": False,
                "checked_parts": 0,
                "mismatches": [{
                    "part_number": "",
                    "kind": "verify_error",
                    "column": "",
                    "expected": "verify_main_write",
                    "actual": str(exc),
                    "delta": None,
                }],
            }
            _safe_log_activity("reconcile_mismatch", f"寫入後核對執行失敗：{exc}")
    return reconcile


def finalize_dispatch_context(
    context: DispatchContext,
    main_path: str,
    result: dict,
    *,
    reconcile: dict | None = None,
    restore_main_on_error: bool = True,
    exclude_order_ids: list[int] | None = None,
) -> dict:
    item = DispatchContext.from_value(context)
    if reconcile is None:
        reconcile = _verify_dispatch_result(main_path, result.get("plan_rows") or [], item.order)

    session = None
    code_changes = []
    try:
        session = db.save_dispatch_session(
            order_id=item.order_id,
            previous_status=item.order["status"],
            backup_path=result.get("backup_path") or "",
            main_file_path=main_path,
        )

        dispatch_records = []
        actual_components = list(result.get("plan_rows") or []) or item.all_components
        for comp in actual_components:
            if comp.get("is_dash") or comp.get("needed_qty", 0) <= 0:
                continue
            part_number = str(comp.get("part_number") or "")
            dispatch_records.append({
                "part_number": part_number,
                "needed_qty": comp["needed_qty"],
                "prev_qty_cs": comp.get("prev_qty_cs", 0),
                "decision": comp.get("decision") or item.decisions.get(part_number.strip().upper(), "None"),
            })
        db.save_dispatch_records(item.order_id, dispatch_records)
        try:
            from .dispatch_precise_rollback import build_dispatch_column_record
            db.save_dispatch_column_record(int(session["id"]), item.order_id, build_dispatch_column_record(
                list(result.get("plan_rows") or []),
                insert_before_code=str(item.order.get("insert_before_code") or ""),
                code_shifts=result.get("code_shifts"),
            ))
        except Exception:
            # 只影響之後能不能精準反悔（沒有紀錄會改用標頭比對 / 整檔還原），不擋發料。
            pass
        db.update_order(item.order_id, status="dispatched")
        if result.get("code_shifts"):
            code_changes = db.apply_dispatch_code_shifts(result["code_shifts"], exclude_order_ids or [item.order_id])
            save_dispatch_code_changes(result["backup_path"], item.order_id, code_changes)
    except Exception:
        if code_changes:
            db.restore_dispatch_code_shifts(code_changes)
        if restore_main_on_error:
            backup_path = str(result.get("backup_path") or "")
            validation = validate_dispatch_backup_reference(backup_path)
            if validation.get("ok"):
                restore_main_from_backup_reference(backup_path, main_path)
        if session:
            db.delete_dispatch_records_for_orders([item.order_id])
            db.mark_dispatch_sessions_rolled_back([int(session["id"])])
            db.update_order(item.order_id, status=item.order["status"], folder=item.order.get("folder", ""))
        raise

    _safe_log_activity(
        "order_dispatched",
        f"訂單 {item.order['po_number']} ({item.order['model']}) 已發料，{result['merged_parts']} 筆 merge",
    )
    return {
        "ok": True,
        "order_id": item.order_id,
        "merged_parts": result["merged_parts"],
        "backup_path": result["backup_path"],
        "session": session,
        "reconcile": reconcile,
    }


def get_dispatch_rollback_unavailable_reason(session: dict | None) -> str:
    if not session:
        return "找不到這筆訂單的發料歷史，無法反悔"
    if int(session.get("main_period_id") or 0) != db.get_current_main_period_id():
        return "這筆發料屬於舊年度主檔，只能保留查帳，不能回復到目前主檔"
    validation = validate_dispatch_backup_reference(session.get("backup_path") or "")
    if not validation.get("ok"):
        return str(validation.get("reason") or "找不到這次發料的主檔備份，無法反悔")
    return ""


def build_dispatch_rollback_availability(orders: list[dict]) -> dict[int, dict]:
    active_by_order_id: dict[int, dict] = {}
    for session in db.get_active_dispatch_sessions():
        try:
            active_by_order_id[int(session["order_id"])] = session
        except (KeyError, TypeError, ValueError):
            continue

    availability: dict[int, dict] = {}
    for order in orders or []:
        try:
            order_id = int(order["id"])
        except (KeyError, TypeError, ValueError):
            continue
        reason = get_dispatch_rollback_unavailable_reason(active_by_order_id.get(order_id))
        availability[order_id] = {"available": not reason, "reason": reason}
    return availability


@main_file_write_unless_counting
def rollback_dispatch_sessions(sessions: list[dict]) -> dict:
    if not sessions:
        raise HTTPException(400, "找不到可反悔的發料紀錄")

    normalized_sessions = [dict(session) for session in sessions if session]
    if not normalized_sessions:
        raise HTTPException(400, "找不到可反悔的發料紀錄")

    first_session = normalized_sessions[0]
    backup_reference = str(first_session.get("backup_path") or "")
    unavailable_reason = get_dispatch_rollback_unavailable_reason(first_session)
    if unavailable_reason:
        raise HTTPException(400, unavailable_reason)

    current_main_path = db.resolve_managed_path(str(db.get_setting("main_file_path") or "").strip(), "main_file_path")
    session_paths = {
        db.resolve_managed_path(str(session.get("main_file_path") or "").strip(), "main_file_path")
        for session in normalized_sessions
        if str(session.get("main_file_path") or "").strip()
    }
    if len(session_paths) > 1:
        raise HTTPException(400, "這批發料使用了不同主檔，無法自動反悔")

    session_main_path = next(iter(session_paths), "")
    restore_target = session_main_path or current_main_path
    if not restore_target:
        raise HTTPException(400, "找不到目前主檔路徑，無法反悔")
    if current_main_path and session_main_path and Path(current_main_path) != Path(session_main_path):
        raise HTTPException(400, "目前主檔已更換，請確認後再反悔")

    crossing = db.get_precise_rollbacks_crossing(str(first_session.get("dispatched_at") or ""))
    if crossing:
        raise HTTPException(
            409,
            "這次發料之後有訂單已用「精準反悔」撤銷，整檔還原會把它們的發料欄位救回來，已停止。"
            "請改對要反悔的訂單逐筆精準反悔。",
        )

    from .completed_code_edit import code_changes_restored_by_full_rollback

    code_changes = code_changes_restored_by_full_rollback(normalized_sessions)
    if code_changes:
        names = "、".join(
            f"{item.get('po_number')} {item.get('model')}（{item.get('old_code')} → {item.get('current_code')}）"
            for item in code_changes
        )
        raise HTTPException(
            409,
            f"這次發料之後有已發料單改過批次代號：{names}。整檔還原會把主檔標頭還原成舊代號、"
            "和訂單代號對不上，已停止。請改用精準反悔，或先把代號改回原值再整檔還原。",
        )

    order_ids = [int(session["order_id"]) for session in normalized_sessions]
    code_change_batches = []
    seen_references = set()
    for session in reversed(normalized_sessions):
        reference = str(session.get("backup_path") or "")
        if reference in seen_references:
            continue
        seen_references.add(reference)
        for changes in read_dispatch_code_changes(reference, order_ids):
            code_change_batches.append(changes)
    db.validate_dispatch_code_shift_restores(code_change_batches)

    restore_target_path = Path(restore_target)
    try:
        restore_result = restore_main_from_backup_reference(
            backup_reference,
            restore_target_path,
            before_order_id=int(first_session["order_id"]),
        )
    except (OSError, ValueError) as exc:
        raise HTTPException(400, str(exc)) from exc
    refresh_snapshot_from_main(str(restore_target_path))

    for changes in code_change_batches:
        db.restore_dispatch_code_shifts(changes)
    session_ids = [int(session["id"]) for session in normalized_sessions]
    db.delete_dispatch_records_for_orders(order_ids)
    st_restore_result = restore_st_package_consumptions(session_ids, order_ids)
    db.mark_dispatch_sessions_rolled_back(session_ids)

    restored_orders = []
    for session in normalized_sessions:
        order_id = int(session["order_id"])
        order = db.get_order(order_id)
        restore_status = session.get("previous_status") or "merged"
        db.update_order(order_id, status=restore_status, folder="")
        restored_orders.append({
            "id": order_id,
            "po_number": order.get("po_number", "") if order else "",
            "model": order.get("model", "") if order else "",
            "status": order.get("status", "") if order else "",
            "restore_status": restore_status,
        })

    restored_draft_orders = restore_recent_committed_merge_drafts(order_ids)

    return {
        "count": len(restored_orders),
        "restored_from": backup_reference,
        "main_backup_path": restore_result.get("main_backup_path", backup_reference),
        "replayed_order_count": int(restore_result.get("replayed_order_count") or 0),
        "main_file_path": str(restore_target_path),
        "orders": restored_orders,
        "restored_draft_order_ids": restored_draft_orders,
        "restored_draft_count": len(restored_draft_orders),
        **st_restore_result,
    }


@main_file_write_unless_counting
def precise_rollback_dispatch_session(session: dict, *, backup_dir: str) -> dict:
    """只撤銷這一筆發料的主檔欄位（尾端刪欄，否則歸零 + 重算後續結餘），其他資料全部保留。

    無法安全執行時 raise PreciseRollbackUnavailable（主檔與資料庫都不會變動）。
    """
    from .dispatch_precise_rollback import (
        ensure_precise_preconditions,
        plan_and_apply,
        _load,
    )
    from .main_event_rollback import PreciseRollbackUnavailable
    from .merge_to_main import backup_main_file, _save_workbook_atomically, ensure_main_header_wrap

    session = dict(session or {})
    order_id = int(session.get("order_id") or 0)
    order = db.get_order(order_id) if order_id else None
    current = db.get_active_dispatch_session(order_id) if order_id else None
    if not current or int(current["id"]) != int(session.get("id") or 0):
        raise PreciseRollbackUnavailable("這筆發料已不是有效的發料紀錄，請重新整理")
    main_path = ensure_precise_preconditions(session, order)

    try:
        workbook = _load(main_path)
    except Exception as exc:
        raise PreciseRollbackUnavailable(f"無法讀取主檔：{exc}") from exc
    try:
        try:
            summary = plan_and_apply(workbook.active, session, order)
        except PreciseRollbackUnavailable:
            raise
        except Exception as exc:  # 試算失敗時主檔還沒動，改走整檔還原
            raise PreciseRollbackUnavailable(f"無法試算精準反悔：{exc}") from exc
        ensure_main_header_wrap(workbook.active)
        main_backup = backup_main_file(main_path, backup_dir)
        _save_workbook_atomically(workbook, main_path)
    finally:
        workbook.close()

    try:
        refresh_snapshot_from_main(main_path)
        session_ids = [int(session["id"])]
        db.delete_dispatch_records_for_orders([order_id])
        st_restore_result = restore_st_package_consumptions(session_ids, [order_id])
        db.mark_dispatch_sessions_rolled_back(session_ids)
        restore_status = session.get("previous_status") or "merged"
        db.update_order(order_id, status=restore_status, folder="")
        restored_draft_orders = restore_recent_committed_merge_drafts([order_id])
        precise = db.save_dispatch_precise_rollback(session, {
            "order_id": order_id,
            "main_backup_path": main_backup,
            **{key: value for key, value in summary.items() if key != "part_deltas"},
            "part_deltas": {part: float(delta) for part, delta in summary["part_deltas"].items()},
        })
    except Exception:
        # 主檔已改但資料庫失敗：把主檔還原回撤銷前，避免兩邊不一致。
        try:
            import shutil
            shutil.copy2(main_backup, main_path)
            refresh_snapshot_from_main(main_path)
        except Exception:
            pass
        raise

    return {
        "mode": "precise",
        "count": 1,
        "main_backup_path": main_backup,
        "main_file_path": main_path,
        "precise": summary,
        "rolled_back_at": precise.get("rolled_back_at", ""),
        "orders": [{
            "id": order_id,
            "po_number": order.get("po_number", ""),
            "model": order.get("model", ""),
            "status": order.get("status", ""),
            "restore_status": restore_status,
        }],
        "restored_draft_order_ids": restored_draft_orders,
        "restored_draft_count": len(restored_draft_orders),
        "replayed_order_count": 0,
        **st_restore_result,
    }


def _ensure_plan_still_pending(plan: DispatchPlan) -> None:
    """拿到鎖後再確認一次：排隊等待期間，同一張單可能已被另一個請求寫入或取消。"""
    for context in plan.contexts:
        order = db.get_order(context.order_id)
        draft = db.get_merge_draft(int(context.draft["id"])) if context.draft else None
        if (
            not order
            or order.get("status") not in ("pending", "merged")
            or (context.draft and (not draft or draft.get("status") != "active"))
        ):
            name = f"{context.order.get('po_number', '')} {context.order.get('model', '')}".strip()
            raise HTTPException(409, f"訂單 {name} 已發料、已取消或副檔已變更，沒有寫入主檔，請重新整理頁面後再試")


# 整段都拿著副檔鎖：主檔已扣料、訂單或副檔還沒標成已發料的空窗內，若有人儲存副檔，
# 會把正在寫入的單重複扣料，或當成失效副檔刪掉。
@main_file_write_unless_counting
@serialized_draft_files
def commit_dispatch_plan(
    plan: DispatchPlan,
    *,
    merge_executor: Callable = merge_row_to_main,
    batch_merge_executor: Callable | None = merge_order_batches_to_main,
    backup_dir: str,
    rollback_executor: Callable = rollback_dispatch_sessions,
    execute_dispatcher: Callable | None = None,
    snapshot_refresher: Callable = refresh_snapshot_from_main,
    progress_callback: Callable[[int, int, dict], None] | None = None,
) -> DispatchCommitResult:
    results: list[dict] = []
    processed_sessions: list[dict] = []
    committed_draft_ids: list[int] = []
    batch_backup_reference = ""
    _ensure_plan_still_pending(plan)

    try:
        use_batch_merge = (
            execute_dispatcher is None
            and batch_merge_executor is not None
            and len(plan.contexts) > 1
        )
        batch_order_results: list[dict] | None = None
        batch_reconcile: dict | None = None
        if use_batch_merge:
            batch_result = batch_merge_executor(
                main_path=plan.main_path,
                batches=[context.to_preview_batch() for context in plan.contexts],
                backup_dir=backup_dir,
            )
            batch_backup_reference = str(batch_result.get("backup_path") or "")
            batch_order_results = list(batch_result.get("order_results") or [])
            if len(batch_order_results) != len(plan.contexts):
                raise RuntimeError("批次主檔寫入結果與訂單數量不一致")
            batch_reconcile = _verify_dispatch_result(
                plan.main_path,
                batch_result.get("plan_rows") or [],
                {"po_number": "批次", "model": f"{len(plan.contexts)} 筆訂單"},
            )

        for index, context in enumerate(plan.contexts):
            if execute_dispatcher is not None:
                result = execute_dispatcher(
                    context.order,
                    context.groups,
                    context.all_components,
                    plan.main_path,
                    context.decisions,
                    context.supplements,
                    is_sample=context.is_sample,
                )
            elif batch_order_results is not None:
                merge_result = dict(batch_order_results[index])
                expected_order_id = context.order_id
                if int(merge_result.get("order_id") or 0) != expected_order_id:
                    raise RuntimeError("批次主檔寫入結果的訂單順序不一致")
                result = finalize_dispatch_context(
                    context,
                    plan.main_path,
                    merge_result,
                    reconcile=(
                        batch_reconcile
                        if index == 0
                        else {"ok": True, "checked_parts": 0, "mismatches": []}
                    ),
                    restore_main_on_error=False,
                    exclude_order_ids=[pending.order_id for pending in plan.contexts[index:]],
                )
            else:
                result = execute_dispatch_context(
                    context,
                    plan.main_path,
                    merge_executor=merge_executor,
                    backup_dir=backup_dir,
                )
            results.append(result)
            if progress_callback is not None:
                try:
                    progress_callback(len(results), len(plan.contexts), result)
                except Exception:
                    pass
            if result.get("session"):
                processed_sessions.append(result["session"])
            if context.draft:
                committed_draft_ids.append(int(context.draft["id"]))
    except Exception:
        if processed_sessions:
            rollback_executor(processed_sessions)
        elif batch_backup_reference:
            restore_main_from_backup_reference(batch_backup_reference, plan.main_path)
        raise

    effective_supplement_allocations = (
        plan.supplement_allocations
        if plan.supplement_allocations is not None
        else build_context_supplement_allocations(plan.contexts)
    )
    if effective_supplement_allocations is not None:
        db.replace_order_supplements(plan.order_ids, effective_supplement_allocations)
    if effective_supplement_allocations:
        session_by_order_id = {
            int(session["order_id"]): int(session["id"])
            for session in processed_sessions
            if session.get("order_id") is not None and session.get("id") is not None
        }
        st_consumption_records: list[dict] = []
        for order_id in plan.order_ids:
            order_allocations = effective_supplement_allocations.get(order_id) or {}
            if not order_allocations:
                continue
            consume_result = consume_st_package_breakdowns({order_id: order_allocations})
            session_id = session_by_order_id.get(order_id)
            if not session_id:
                continue
            for detail in consume_result.get("details") or []:
                st_consumption_records.append({
                    "dispatch_session_id": session_id,
                    "order_id": order_id,
                    **detail,
                })
        if st_consumption_records:
            db.save_st_dispatch_consumptions(st_consumption_records)

    if plan.use_drafts and committed_draft_ids:
        for draft_id in committed_draft_ids:
            db.mark_merge_draft_committed(draft_id)
        remaining_active_orders = normalize_order_ids([
            item.get("order_id")
            for item in db.get_active_merge_drafts()
            if item.get("order_id") is not None
        ])
        if remaining_active_orders:
            # 只更新其他單的計算結果；副檔 Excel 等下載時才產生（逐檔重算公式很慢）。
            rebuild_merge_drafts(remaining_active_orders, write_files=False, sync_bom_files=False)

    snapshot_refresher(plan.main_path)
    return DispatchCommitResult(plan=plan, results=results, committed_draft_ids=committed_draft_ids)
