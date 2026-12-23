import os
import json
import hashlib
from typing import Dict, Any, Callable, Optional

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

def calculate_sha256(data: bytes) -> str:
    """Tính mã băm SHA-256 cho mảng bytes."""
    return hashlib.sha256(data).hexdigest()

def create_metainfo(file_path: str, piece_length: Optional[int] = None, tracker_url: str = "127.0.0.1:8000",
                    on_progress: Optional[Callable[[int, int], None]] = None) -> Dict[str, Any]:
    """
    Chia nhỏ tập tin thành các mảnh (Piece) và tạo Dictionary metainfo (tương tự file .torrent).
    piece_length: để None thì tự chọn theo dung lượng file.
    on_progress(done, total): gọi sau mỗi mảnh được băm (dùng cho thanh tiến độ trên giao diện).
    """
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Tập tin không tồn tại: {file_path}")

    file_size = os.path.getsize(file_path)
    if piece_length is None:
        piece_length = choose_piece_length(file_size)
    file_name = os.path.basename(file_path)
    total_pieces = (file_size + piece_length - 1) // piece_length
    if total_pieces > MAX_PIECES:
        raise ValueError(f"File quá lớn: cần {total_pieces} mảnh, tối đa {MAX_PIECES} mảnh")

    pieces = []
    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(piece_length)
            if not chunk:
                break
            pieces.append(calculate_sha256(chunk))
            if on_progress:
                on_progress(len(pieces), total_pieces)

    # Cấu trúc nội dung thông tin tập tin
    info = {
        "name": file_name,
        "file_size": file_size,
        "piece_length": piece_length,
        "pieces": pieces
    }

    # Tính info_hash: Mã băm SHA-256 đại diện duy nhất cho tập tin này trong hệ thống P2P
    canonical_info_str = json.dumps(info, sort_keys=True)
    info_hash = calculate_sha256(canonical_info_str.encode('utf-8'))

    metainfo = {
        "tracker": tracker_url,
        "info_hash": info_hash,
        "info": info
    }

    return metainfo

def save_metainfo(metainfo: Dict[str, Any], output_path: str) -> None:
    """Lưu dữ liệu metainfo ra file JSON."""
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(metainfo, f, indent=4, ensure_ascii=False)

def load_metainfo(meta_path: str) -> Dict[str, Any]:
    """Đọc file metadata từ đĩa."""
    with open(meta_path, "r", encoding="utf-8") as f:
        return json.load(f)
