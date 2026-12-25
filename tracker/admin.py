"""Cổng quản trị cục bộ của tracker, dùng cho ``tracker_ctl.py``.

Chỉ lắng nghe trên 127.0.0.1 nên không truy cập được từ Internet. Khi tracker có
``P2P_TRACKER_SECRET``, người dùng trên cùng máy cũng phải biết bí mật này.
"""

import socket
import threading
from typing import Any, Dict, Optional

from protocol.auth import authenticate_client
from protocol.messages import recv_msg, send_msg

from .stats import collect_stats

DEFAULT_ADMIN_PORT = 8001


class AdminServer:
    HOST = "127.0.0.1"
    REQUEST_TIMEOUT = 5.0
    MAX_CONNECTIONS = 8

    def __init__(self, tracker, port: int = DEFAULT_ADMIN_PORT):
        self.tracker = tracker
        self.port = port
        self._sock: Optional[socket.socket] = None
        self._thread: Optional[threading.Thread] = None
        self._slots = threading.BoundedSemaphore(self.MAX_CONNECTIONS)
        self._stopping = threading.Event()

    def start(self) -> None:
        """Mở cổng quản trị. Ném OSError nếu cổng đang được dùng."""
        # create_server tự đặt SO_REUSEADDR trên Linux và không đặt trên Windows.
        self._sock = socket.create_server((self.HOST, self.port), backlog=8)
        self.port = self._sock.getsockname()[1]
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stopping.set()
        if self._sock is None:
            return
        try:
            self._sock.shutdown(socket.SHUT_RDWR)  # Đánh thức accept() trên Linux
        except OSError:
            pass
        self._sock.close()
        if self._thread:
            self._thread.join(timeout=1.0)

    def _accept_loop(self) -> None:
        while not self._stopping.is_set():
            try:
                conn, _ = self._sock.accept()
            except OSError as exc:
                if self._stopping.is_set():
                    return
                print(f"[Tracker Admin] Lỗi nhận kết nối: {exc}")
                self._stopping.wait(0.5)
                continue
            if not self._slots.acquire(blocking=False):
                conn.close()
                continue
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        try:
            with conn:
                conn.settimeout(self.REQUEST_TIMEOUT)
                if authenticate_client(conn, self.tracker.auth_secret):
                    send_msg(conn, self._handle(recv_msg(conn)))
        except (OSError, EOFError, ValueError):
            pass  # Client đóng sớm hoặc gửi sai định dạng; không ảnh hưởng tracker.
        except Exception as exc:
            print(f"[Tracker Admin] Lỗi xử lý lệnh: {exc}")
        finally:
            self._slots.release()

    def _handle(self, request: Dict[str, Any]) -> Dict[str, Any]:
        command = request.get("cmd")
        if command == "stats":
            return {"ok": True, "stats": collect_stats(self.tracker)}
        if command not in ("kick", "block", "unblock"):
            return {"ok": False, "error": "Lệnh không hợp lệ"}

        peer_id = request.get("peer_id")
        if not isinstance(peer_id, str) or not 1 <= len(peer_id) <= 64:
            return {"ok": False, "error": "peer_id phải dài 1–64 ký tự"}
        state = self.tracker.state
        if command == "block":
            removed = state.block_peer(peer_id)
            return {"ok": True, "message": f"Đã chặn {peer_id}, gỡ khỏi {removed} file"}
        if command == "unblock":
            if state.unblock_peer(peer_id):
                return {"ok": True, "message": f"Đã bỏ chặn {peer_id}"}
            return {"ok": False, "error": f"{peer_id} không nằm trong danh sách chặn"}
        removed = sum(state.remove_peer(swarm["info_hash"], peer_id)
                      for swarm in state.snapshot()["swarms"])
        if removed:
            return {"ok": True, "message": f"Đã gỡ {peer_id} khỏi {removed} file"}
        return {"ok": False, "error": f"{peer_id} không có trong file nào"}
