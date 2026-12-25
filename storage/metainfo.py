import os
import json
import hashlib
import unicodedata
from typing import Dict, Any, Callable, List, Optional, Tuple

from storage.safe_path import UnsafeMetaError, check_component, check_files

from protocol.messages import MAX_PIECES

def choose_piece_length(file_size: int) -> int:
    """
    Chọn kích thước mảnh theo dung lượng file để số mảnh không quá nhiều.

    Tối đa 1 MiB để mỗi mảnh luôn lọt giới hạn 2 MiB của một thông điệp TCP/relay.
    """
    if file_size <= 256 * 1024 * 1024:
        return 256 * 1024
    if file_size <= 1024 * 1024 * 1024:
        return 512 * 1024
    return 1024 * 1024

# Tệp hệ thống do Windows/macOS tự sinh, không đưa vào thư mục chia sẻ.
_SKIP_NAMES = {"desktop.ini", "thumbs.db", ".ds_store"}


def calculate_sha256(data: bytes) -> str:
    """Tính mã băm SHA-256 cho mảng bytes."""
    return hashlib.sha256(data).hexdigest()


def compute_info_hash(info: Dict[str, Any]) -> str:
    """info_hash = SHA-256 của toàn bộ phần ``info`` dưới dạng JSON (khóa đã sắp xếp)."""
    return calculate_sha256(json.dumps(info, sort_keys=True).encode("utf-8"))


def collect_files(root: str) -> List[Tuple[List[str], int, str]]:
    """
    Liệt kê các tệp trong thư mục ``root`` theo thứ tự cố định.

    Returns:
        Danh sách ``(path_parts, size, abs_path)``, sắp theo ``path_parts`` sau khi
        chuẩn hóa NFC, nên tạo meta hai lần cho cùng thư mục ra cùng ``info_hash``.
        Bỏ qua liên kết tượng trưng và tệp hệ thống; thư mục rỗng không được ghi lại.
    """
    files = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if not os.path.islink(os.path.join(dirpath, d))]
        for fname in filenames:
            full = os.path.join(dirpath, fname)
            if os.path.islink(full) or fname.lower() in _SKIP_NAMES:
                continue
            rel = os.path.relpath(full, root).split(os.sep)
            parts = [unicodedata.normalize("NFC", p) for p in rel]
            files.append((parts, os.path.getsize(full), full))
    files.sort(key=lambda f: f[0])
    return files


def path_total_size(path: str) -> int:
    """Kích thước tệp, hoặc tổng kích thước các tệp sẽ được chia sẻ trong thư mục."""
    if os.path.isdir(path):
        return sum(size for _, size, _ in collect_files(path))
    return os.path.getsize(path)


def create_metainfo(file_path: str, piece_length: Optional[int] = None, tracker_url: str = "127.0.0.1:8000",
                    on_progress: Optional[Callable[[int, int], None]] = None) -> Dict[str, Any]:
    """
    Chia nhỏ tập tin (hoặc cả thư mục) thành các mảnh và tạo metainfo (tương tự file .torrent).

    Với thư mục, các tệp được nối lại thành một dãy byte theo thứ tự trong ``files``
    rồi mới cắt mảnh, nên một mảnh có thể nằm vắt qua nhiều tệp (như torrent nhiều
    tệp của BitTorrent v1).
    piece_length: để None thì tự chọn theo dung lượng file (thư mục: tổng dung lượng các tệp).
    on_progress(done, total): gọi sau mỗi mảnh được băm (dùng cho thanh tiến độ trên giao diện).
    """
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Tập tin không tồn tại: {file_path}")

    is_dir = os.path.isdir(file_path)
    name = os.path.basename(os.path.normpath(file_path))
    if is_dir:
        entries = collect_files(file_path)
        if not entries:
            raise ValueError("Thư mục không có tệp nào để chia sẻ.")
        name = unicodedata.normalize("NFC", name)
        sources = [(full, size) for _, size, full in entries]
        files_meta = [{"path": parts, "length": size} for parts, size, _ in entries]
    else:
        sources = [(file_path, os.path.getsize(file_path))]
        files_meta = None

    file_size = sum(size for _, size in sources)
    if piece_length is None:
        piece_length = choose_piece_length(file_size)
    total_pieces = (file_size + piece_length - 1) // piece_length
    if total_pieces > MAX_PIECES:
        raise ValueError(f"File quá lớn: cần {total_pieces} mảnh, tối đa {MAX_PIECES} mảnh")

    pieces = []
    hasher = hashlib.sha256()
    filled = 0
    for path, _ in sources:
        with open(path, "rb") as f:
            while True:
                chunk = f.read(piece_length - filled)
                if not chunk:
                    break
                hasher.update(chunk)
                filled += len(chunk)
                if filled == piece_length:
                    pieces.append(hasher.hexdigest())
                    hasher, filled = hashlib.sha256(), 0
                    if on_progress:
                        on_progress(len(pieces), total_pieces)
    if filled:
        pieces.append(hasher.hexdigest())
        if on_progress:
            on_progress(len(pieces), total_pieces)

    if len(pieces) != total_pieces:
        raise ValueError("Tệp nguồn thay đổi kích thước trong lúc băm, hãy chia sẻ lại.")

    # Cấu trúc nội dung thông tin tập tin
    info = {
        "name": name,
        "file_size": file_size,
        "piece_length": piece_length,
        "pieces": pieces
    }
    if files_meta is not None:
        info["files"] = files_meta
        check_files(name, files_meta, file_size)

    metainfo = {
        "tracker": tracker_url,
        "info_hash": compute_info_hash(info),
        "info": info
    }

    return metainfo


def validate_metainfo(meta: Dict[str, Any]) -> None:
    """
    Kiểm tra meta trước khi dùng nó để tạo tệp trên đĩa.

    Raises:
        UnsafeMetaError: tên/đường dẫn không an toàn hoặc các con số không khớp nhau.
    """
    try:
        info = meta["info"]
        name = info["name"]
        file_size = info["file_size"]
        piece_length = info["piece_length"]
        pieces = info["pieces"]
    except (KeyError, TypeError):
        raise UnsafeMetaError("File .meta.json thiếu trường bắt buộc.")
    check_component(name)
    if not isinstance(file_size, int) or file_size < 0 or not isinstance(piece_length, int) or piece_length <= 0:
        raise UnsafeMetaError("Kích thước trong meta không hợp lệ.")
    if not isinstance(pieces, list) or len(pieces) != (file_size + piece_length - 1) // piece_length:
        raise UnsafeMetaError("Số mảnh không khớp với kích thước.")
    if "files" in info:
        check_files(name, info["files"], file_size)


def save_metainfo(metainfo: Dict[str, Any], output_path: str) -> None:
    """Lưu dữ liệu metainfo ra file JSON."""
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(metainfo, f, indent=4, ensure_ascii=False)


def load_metainfo(meta_path: str) -> Dict[str, Any]:
    """Đọc file metadata từ đĩa."""
    with open(meta_path, "r", encoding="utf-8") as f:
        return json.load(f)
