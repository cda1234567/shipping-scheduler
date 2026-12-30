from __future__ import annotations

from contextlib import contextmanager
from functools import wraps
import threading
from typing import Callable, Iterator, TypeVar


_MAIN_FILE_WRITE_LOCK = threading.RLock()
_HOLDER = threading.local()
_T = TypeVar("_T")


@contextmanager
def hold_main_file_lock() -> Iterator[bool]:
    """拿主檔鎖；回傳是不是這個執行緒最外層的一次（False 代表已在另一個寫入裡面）。"""
    with _MAIN_FILE_WRITE_LOCK:
        depth = getattr(_HOLDER, "depth", 0)
        _HOLDER.depth = depth + 1
        try:
            yield depth == 0
        finally:
            _HOLDER.depth = depth


def serialized_main_file_write(func: Callable[..., _T]) -> Callable[..., _T]:
    """讓同一程序內所有主檔寫入依序執行，避免 Excel 寫到一半被另一請求讀寫。"""

    @wraps(func)
    def wrapped(*args, **kwargs):
        with hold_main_file_lock():
            return func(*args, **kwargs)

    return wrapped
