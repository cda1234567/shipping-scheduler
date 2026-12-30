"""不列入計算的正航調撥單號（comProdRec Flag=400 的 BillNO）。

用在：待調撥、一鍵調撥可撥量（st_pending_transfer）、低庫存領用量（low_stock）。
只認明確單號，不依備註或調撥方向判斷；要增減時只改 EXCLUDED_TRANSFER_BILLS。
"""
from __future__ import annotations

from typing import Tuple

EXCLUDED_TRANSFER_BILLS: Tuple[str, ...] = (
    "RM-20261230001",  # 2026-12-30 Andy 指示不算
    "RM-20261230002",  # 2026-12-30 Andy 指示不算
    "RM-20261230003",  # 2026-12-30 15:44 ST 補單，Andy 指示「要，一樣排除」
    "RM-20261230004",  # 2026-12-30 15:48 TABLEAU 補單，Andy 指示「排除」
)


def exclusion_sql() -> Tuple[str, Tuple[str, ...]]:
    """回傳（SQL 條件, 參數）；條件開頭帶 AND，清單為空時不加條件。"""
    bills = tuple(EXCLUDED_TRANSFER_BILLS)
    if not bills:
        return "", ()
    return f" AND BillNO NOT IN ({','.join(['%s'] * len(bills))})", bills
