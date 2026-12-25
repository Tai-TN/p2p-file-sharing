import os
import bisect
import threading
import hashlib
from collections import OrderedDict
from typing import Dict, Any, Iterator, List, Optional, Tuple

from storage.metainfo import validate_metainfo
from storage.safe_path import resolve_inside

# Số tệp mở cùng lúc tối đa; thư mục hàng nghìn tệp nhỏ không làm cạn giới hạn của hệ điều hành.
MAX_OPEN_FILES = 64


class _FileSpan:
    """Một tệp thật trên đĩa và khoảng byte nó chiếm trong dãy byte ghép [start, start + length)."""
    __slots__ = ("path", "start", "length")

    def __init__(self, path: str, start: int, length: int):
        self.path = path
        self.start = start
        self.length = length


class PieceManager:
    """
    Quản lý việc đọc, ghi các mảnh (Piece) của một tệp hoặc một thư mục trên đĩa.

    Thư mục được coi như một dãy byte ghép từ các tệp theo thứ tự trong ``info.files``.
    Mảnh i chiếm byte [i × piece_length, …) của dãy đó; khi đọc/ghi, mảnh được tách
    thành các đoạn ứng với từng tệp thật nhờ bảng offset (một mảnh có thể vắt qua
    nhiều tệp). Tệp đơn là trường hợp danh sách chỉ có một tệp.

    Đảm bảo an toàn đa luồng (Thread-safe) khi nhiều worker thread tải và ghi đồng thời.
    """
    def __init__(self, target_file_path: str, metainfo: Dict[str, Any]):
        # Kiểm tra tên/đường dẫn trước khi tạo bất kỳ tệp nào (meta có thể do người khác gửi).
        validate_metainfo(metainfo)

        self.target_file_path = target_file_path
        self.metainfo = metainfo
        self.info = metainfo["info"]
        self.file_size = self.info["file_size"]
        self.piece_length = self.info["piece_length"]
        self.expected_hashes = self.info["pieces"]
        self.num_pieces = len(self.expected_hashes)
        self.is_multi_file = "files" in self.info

        # Bảng offset: mỗi tệp thật và vị trí của nó trong dãy byte ghép.
        self.spans: List[_FileSpan] = []
        if self.is_multi_file:
            pos = 0
            for entry in self.info["files"]:
                path = resolve_inside(target_file_path, entry["path"])
                self.spans.append(_FileSpan(path, pos, entry["length"]))
                pos += entry["length"]
        else:
            self.spans.append(_FileSpan(target_file_path, 0, self.file_size))
        self._starts = [s.start for s in self.spans]
        self.file_count = len(self.spans)

        # Thread lock ngăn ngừa ghi đè vị trí seek() khi nhiều luồng truy cập file cùng lúc
        self.file_lock = threading.Lock()

        # Bitfield: Danh sách boolean đánh dấu mảnh nào đã tải đúng, mảnh nào chưa
        self.bitfield: List[bool] = [False] * self.num_pieces

        # Đánh dấu xem file (hoặc thư mục) có phải mới tạo (chưa có dữ liệu) hay không
        self.is_new_file = not os.path.exists(self.target_file_path)

        # Các file handle đang mở, sắp theo lần dùng gần nhất (LRU), bảo vệ bằng file_lock
        self._handles: "OrderedDict[str, Any]" = OrderedDict()

        # Chuẩn bị file đĩa và quét kiểm tra các piece đã sẵn có
        self._initialize_storage()

    # ── Tệp trên đĩa ─────────────────────────────────────────────────── #

    def _get_handle(self, path: str, write: bool = False):
        """
        Lấy file handle của ``path``; đóng tệp lâu không dùng nhất nếu đã mở quá nhiều.

        Chỉ mở quyền ghi khi cần ghi: bên chia sẻ chỉ đọc, nên vẫn gửi được các tệp
        có thuộc tính chỉ đọc (ví dụ tệp trong ``.git/objects``).
        """
        entry = self._handles.get(path)
        if entry is not None:
            handle, writable = entry
            if not handle.closed and (writable or not write):
                self._handles.move_to_end(path)
                return handle
            try:
                handle.close()
            except Exception:
                pass
            del self._handles[path]
        while len(self._handles) >= MAX_OPEN_FILES:
            _, (old, _) = self._handles.popitem(last=False)
            try:
                old.close()
            except Exception:
                pass
        handle = open(path, "r+b" if write else "rb")
        self._handles[path] = (handle, write)
        return handle

    def close(self) -> None:
        """Đóng mọi file handle an toàn khi hoàn thành."""
        with self.file_lock:
            for handle, _ in self._handles.values():
                try:
                    if not handle.closed:
                        handle.close()
                except Exception:
                    pass
            self._handles.clear()

    def _initialize_storage(self) -> None:
        """
        Tạo cây thư mục và các tệp trống đúng kích thước (nếu chưa có).
        Tệp đã tồn tại được giữ nguyên; các mảnh trong đó sẽ được kiểm tra lại khi cần.
        """
        with self.file_lock:
            for span in self.spans:
                if os.path.exists(span.path):
                    continue
                os.makedirs(os.path.dirname(os.path.abspath(span.path)), exist_ok=True)
                with open(span.path, "wb") as f:
                    # Tiền phân bổ dung lượng file (Pre-allocate file size)
                    f.truncate(span.length)

    def data_paths(self) -> List[str]:
        """Đường dẫn các tệp thật mà PieceManager này quản lý."""
        return [s.path for s in self.spans]

    def delete_data(self) -> None:
        """
        Xóa các tệp dữ liệu (dùng khi gỡ một lượt tải dở) và các thư mục rỗng còn lại.
        Chỉ xóa đúng các tệp có trong meta, không xóa tệp lạ người dùng tự bỏ vào.
        """
        self.close()
        for path in self.data_paths():
            try:
                if os.path.isfile(path):
                    os.remove(path)
            except OSError:
                pass
        if self.is_multi_file:
            root = os.path.realpath(self.target_file_path)
            dirs = {os.path.dirname(p) for p in self.data_paths()}
            for d in sorted(dirs, key=len, reverse=True):
                while d.startswith(root) and os.path.isdir(d):
                    try:
                        os.rmdir(d)  # Chỉ thành công khi thư mục đã rỗng.
                    except OSError:
                        break
                    if d == root:
                        break
                    d = os.path.dirname(d)

    # ── Ánh xạ mảnh → tệp ────────────────────────────────────────────── #

    def _iter_spans(self, offset: int, length: int) -> Iterator[Tuple[_FileSpan, int, int]]:
        """
        Tách đoạn [offset, offset + length) của dãy byte ghép thành các đoạn trong từng tệp.

        Yields:
            ``(span, vị trí trong tệp, số byte)``; tệp 0 byte tự được bỏ qua.
        """
        end = offset + length
        i = bisect.bisect_right(self._starts, offset) - 1
        pos = offset
        while pos < end and i < len(self.spans):
            span = self.spans[i]
            take = min(end, span.start + span.length) - pos
            if take > 0:
                yield span, pos - span.start, take
                pos += take
            i += 1

    def verify_all_pieces(self, on_progress=None) -> None:
        """Xác minh toàn bộ các piece hiện có trên đĩa so với SHA-256 mong đợi.

        on_progress(done, total): gọi sau mỗi mảnh (dùng cho thanh tiến độ trên giao diện).
        """
        for i in range(self.num_pieces):
            piece_data = self._read_raw_piece(i)
            if piece_data and self._hash_matches(i, piece_data):
                self.bitfield[i] = True
            else:
                self.bitfield[i] = False
            if on_progress:
                on_progress(i + 1, self.num_pieces)

    def _get_piece_bounds(self, piece_index: int) -> tuple:
        """Tính offset bắt đầu (trong dãy byte ghép) và độ dài thực tế của mảnh thứ piece_index."""
        offset = piece_index * self.piece_length
        if piece_index == self.num_pieces - 1:
            # Piece cuối cùng có thể nhỏ hơn piece_length chuẩn
            length = self.file_size - offset
        else:
            length = self.piece_length
        return offset, length

    def _hash_matches(self, piece_index: int, data: bytes) -> bool:
        """Kiểm tra mã băm SHA-256 của data có trùng với expected_hashes[piece_index] không."""
        computed = hashlib.sha256(data).hexdigest()
        return computed == self.expected_hashes[piece_index]

    def _read_raw_piece(self, piece_index: int) -> Optional[bytes]:
        """Đọc raw bytes của mảnh piece_index từ một hoặc nhiều tệp trên đĩa."""
        if piece_index < 0 or piece_index >= self.num_pieces:
            return None

        offset, length = self._get_piece_bounds(piece_index)
        parts = []
        with self.file_lock:
            try:
                for span, file_offset, size in self._iter_spans(offset, length):
                    f = self._get_handle(span.path)
                    f.seek(file_offset)
                    chunk = f.read(size)
                    if len(chunk) != size:
                        return None
                    parts.append(chunk)
            except Exception as e:
                print(f"[Storage Error] Lỗi đọc piece {piece_index}: {e}")
                return None
        data = b"".join(parts)
        return data if len(data) == length else None

    def read_piece(self, piece_index: int) -> Optional[bytes]:
        """Đọc mảnh piece_index chỉ khi nó khả dụng và hợp lệ (bitfield == True)."""
        if not self.has_piece(piece_index):
            return None
        return self._read_raw_piece(piece_index)

    def write_piece(self, piece_index: int, data: bytes) -> bool:
        """
        Ghi dữ liệu mảnh vừa tải về vào đúng vị trí trong (các) tệp trên đĩa.
        Chỉ ghi khi SHA-256 hash của dữ liệu tải về hoàn toàn hợp lệ.
        """
        if piece_index < 0 or piece_index >= self.num_pieces:
            return False

        offset, expected_length = self._get_piece_bounds(piece_index)
        if len(data) != expected_length:
            print(f"[Storage Error] Piece {piece_index} sai độ dài: nhận {len(data)}, chờ {expected_length}")
            return False

        # Kiểm tra Checksum SHA-256 trước, mảnh hỏng không chạm vào tệp nào
        if not self._hash_matches(piece_index, data):
            print(f"[Storage Error] Piece {piece_index} bị hỏng Checksum SHA-256!")
            return False

        # Ghi từng đoạn vào đúng tệp, đúng vị trí, với Thread Lock
        view = memoryview(data)
        with self.file_lock:
            try:
                pos = 0
                for span, file_offset, size in self._iter_spans(offset, expected_length):
                    f = self._get_handle(span.path, write=True)
                    f.seek(file_offset)
                    f.write(view[pos:pos + size])
                    f.flush()
                    pos += size

                # Cập nhật trạng thái bitfield
                self.bitfield[piece_index] = True
                return True
            except Exception as e:
                print(f"[Storage Error] Lỗi khi ghi piece {piece_index}: {e}")
                return False

    def mark_all_pieces_valid(self) -> None:
        """
        Đánh dấu toàn bộ mảnh trong bitfield là hợp lệ (chỉ dùng ngay sau khi vừa hash xong).
        """
        # Chỉ dùng sau khi vừa tạo mới .meta.json từ chính file nguồn để tránh hash lại lần hai.
        with self.file_lock:
            self.bitfield = [True] * self.num_pieces

    def has_piece(self, piece_index: int) -> bool:
        if 0 <= piece_index < self.num_pieces:
            return self.bitfield[piece_index]
        return False

    def get_bitfield(self) -> List[bool]:
        return list(self.bitfield)

    def missing_pieces(self) -> List[int]:
        """Trả về danh sách chỉ số các piece còn thiếu."""
        return [i for i, owned in enumerate(self.bitfield) if not owned]

    def is_complete(self) -> bool:
        """Kiểm tra file đã tải hoàn tất 100% chưa."""
        return all(self.bitfield)

    def completed_pieces_count(self) -> int:
        """Trả về số lượng piece đã tải xong."""
        return sum(1 for b in self.bitfield if b)

    def progress_percentage(self) -> float:
        """Tính % tiến độ tải hiện tại."""
        if self.num_pieces == 0:
            return 100.0 if self.file_size == 0 else 0.0
        return (self.completed_pieces_count() / self.num_pieces) * 100.0