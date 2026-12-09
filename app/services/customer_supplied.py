"""客供料判斷（老闆定案）：料號去空白、轉大寫後以 -TAB 結尾才算客供料。

只「含」-TAB 但不在結尾的（例 OC-10935B-TAB-C）不是客供料。
"""
from __future__ import annotations

from typing import Any

CUSTOMER_SUPPLIED_SUFFIX = "-TAB"


def is_customer_supplied(part: Any) -> bool:
    """料號（strip + upper）以 -TAB 結尾 → 客供料。None / 空白 → False。"""
    return str(part if part is not None else "").strip().upper().endswith(CUSTOMER_SUPPLIED_SUFFIX)
