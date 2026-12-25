"""
Kiểm tra tên và đường dẫn trong ``.meta.json`` trước khi tạo tệp trên đĩa.

File ``.meta.json`` do người khác gửi tới nên mọi tên tệp trong đó là dữ liệu
không tin cậy. Thiếu bước này, một meta có ``"path": ["..", "..", "x.dll"]``
sẽ ghi đè tệp nằm ngoài thư mục tải về (lỗi path traversal).
"""
import os
import re
from typing import Any, Dict, List

# Tên thiết bị của Windows: mở ra thiết bị chứ không phải tệp, kể cả khi có đuôi (nul.txt).
_WINDOWS_RESERVED = {"CON", "PRN", "AUX", "NUL",
                     *(f"COM{i}" for i in range(1, 10)),
                     *(f"LPT{i}" for i in range(1, 10))}
# Ký tự cấm trên Windows, dấu phân cách thư mục và ký tự điều khiển 0–31.
_FORBIDDEN_CHARS = re.compile(r'[<>:"|?*/\\\x00-\x1f]')

MAX_FILES = 50_000      # Chặn meta độc làm app treo khi tạo hàng triệu tệp.
MAX_DEPTH = 32          # Số cấp thư mục tối đa trong một đường dẫn.
MAX_PATH_CHARS = 240    # Chừa chỗ dưới giới hạn 260 ký tự mặc định của Windows.


class UnsafeMetaError(ValueError):
    """Meta có tên hoặc đường dẫn không an toàn; không tạo tệp nào."""


def check_component(part: Any) -> str:
    """Kiểm tra một thành phần tên (một cấp thư mục hoặc tên tệp)."""
    if not isinstance(part, str) or not part:
        raise UnsafeMetaError("Đường dẫn có thành phần rỗng.")
    if part in (".", ".."):
        raise UnsafeMetaError(f"Đường dẫn chứa '{part}'.")
    if _FORBIDDEN_CHARS.search(part):
        raise UnsafeMetaError(f"Tên '{part}' chứa ký tự không được phép.")
    if part[-1] in (" ", "."):
        raise UnsafeMetaError(f"Tên '{part}' kết thúc bằng dấu cách hoặc dấu chấm.")
    if part.split(".")[0].upper() in _WINDOWS_RESERVED:
        raise UnsafeMetaError(f"Tên '{part}' là tên dành riêng của Windows.")
    return part


def check_files(name: str, files: List[Dict[str, Any]], file_size: int) -> None:
    """
    Kiểm tra toàn bộ danh sách ``files`` của một meta thư mục.

    Raises:
        UnsafeMetaError: nếu có bất kỳ đường dẫn nào không an toàn hoặc danh sách
            không khớp với ``file_size``. Một đường dẫn sai là từ chối cả meta.
    """
    check_component(name)
    if not isinstance(files, list) or not files:
        raise UnsafeMetaError("Danh sách tệp rỗng.")
    if len(files) > MAX_FILES:
        raise UnsafeMetaError(f"Quá nhiều tệp ({len(files)} > {MAX_FILES}).")

    seen_files = set()   # So sánh không phân biệt hoa thường như Windows.
    seen_dirs = set()
    total = 0
    for entry in files:
        if not isinstance(entry, dict):
            raise UnsafeMetaError("Mục tệp không hợp lệ.")
        parts = entry.get("path")
        length = entry.get("length")
        if not isinstance(parts, list) or not parts:
            raise UnsafeMetaError("Mục tệp thiếu đường dẫn.")
        if len(parts) > MAX_DEPTH:
            raise UnsafeMetaError("Thư mục lồng quá sâu.")
        if not isinstance(length, int) or isinstance(length, bool) or length < 0:
            raise UnsafeMetaError("Kích thước tệp không hợp lệ.")
        for part in parts:
            check_component(part)
        if len(name) + sum(len(p) + 1 for p in parts) > MAX_PATH_CHARS:
            raise UnsafeMetaError("Đường dẫn quá dài.")

        key = tuple(p.lower() for p in parts)
        if key in seen_files or key in seen_dirs:
            raise UnsafeMetaError(f"Trùng tên: {'/'.join(parts)}")
        seen_files.add(key)
        for depth in range(1, len(key)):
            seen_dirs.add(key[:depth])
        total += length

    if seen_files & seen_dirs:
        raise UnsafeMetaError("Một đường dẫn vừa là tệp vừa là thư mục.")
    if total != file_size:
        raise UnsafeMetaError("Tổng kích thước các tệp không khớp file_size.")


def resolve_inside(root: str, parts: List[str]) -> str:
    """
    Ghép ``root`` với các thành phần đường dẫn và bảo đảm kết quả nằm trong ``root``.

    Đây là lớp chặn cuối, phòng khi ``check_component`` bỏ sót trường hợp nào đó.
    """
    root_real = os.path.realpath(root)
    target = os.path.realpath(os.path.join(root_real, *parts))
    if os.path.commonpath([root_real, target]) != root_real or target == root_real:
        raise UnsafeMetaError("Đường dẫn nằm ngoài thư mục tải về.")
    return target
