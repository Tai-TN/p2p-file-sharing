"""Quản lý một kết nối TCP lâu dài giữa hai Peer."""

from __future__ import annotations

import socket
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from protocol.messages import (
    MessageType,
    create_handshake_msg,
    create_interested_msg,
    create_pex_msg,
    create_request_msg,
    enable_tcp_nodelay,
    recv_msg,
    send_msg,
)
from protocol.secure import SecureChannel, new_keypair


class PeerConnection:
    """Đóng gói socket, handshake và trạng thái choking của một Peer."""

    def __init__(
        self,
        local_peer_id: str,
        remote_peer_id: str,
        info_hash: str,
        ip: str,
        port: int,
        on_have: Optional[Any] = None,
        encrypt: bool = True,
    ) -> None:
        self.local_peer_id = local_peer_id
        self.remote_peer_id = remote_peer_id
        self.info_hash = info_hash
        self.ip = ip
        self.port = port
        self.on_have = on_have
        self.encrypt = encrypt

        self.socket: Optional[socket.socket] = None
        self.bitfield: List[bool] = []
        self.is_choked = True
        self.is_interested = False
        # Message điều khiển nhận trước REQUEST kế tiếp được giữ lại tại đây.
        self.pending_message: Optional[Dict[str, Any]] = None
        # Dùng để biết connection còn hoạt động gần đây hay đã bỏ lâu.
        self.last_activity = time.monotonic()
        self._send_lock = threading.Lock()

    def connect(self, timeout: float = 5.0) -> bool:
        """
        Mở socket TCP tới peer từ xa, bật TCP_NODELAY, thực hiện handshake và nhận bitfield.

        Args:
            timeout: Thời gian chờ kết nối và handshake tính theo giây.

        Returns:
            True nếu kết nối và bắt tay thành công, False nếu có lỗi.
        """
        if self.socket is not None:
            return True

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.settimeout(timeout)
            sock.connect((self.ip, self.port))
            enable_tcp_nodelay(sock)

            private_key, my_pubkey = new_keypair()
            if not self.send(create_handshake_msg(self.info_hash, self.local_peer_id, my_pubkey,
                                                  plain=not self.encrypt), sock):
                raise ConnectionError("Không gửi được HANDSHAKE")

            response = recv_msg(sock)
            if (
                not response
                or response.get("type") != MessageType.HANDSHAKE_RESPONSE.value
                or response.get("info_hash") != self.info_hash
            ):
                raise ConnectionError("HANDSHAKE_RESPONSE không hợp lệ")

            # Từ đây mọi thông điệp (kể cả BITFIELD) đều được mã hóa, trừ khi cả hai máy cùng tắt.
            if self.encrypt or response.get("plain") is not True:
                sock = SecureChannel(sock, private_key, response.get("pubkey"),
                                     self.info_hash, is_initiator=True)

            bitfield_msg = recv_msg(sock)
            if not bitfield_msg or bitfield_msg.get("type") != MessageType.BITFIELD.value:
                raise ConnectionError("Không nhận được BITFIELD")

            self.bitfield = self._validate_bitfield(bitfield_msg.get("bitfield"))
            self.socket = sock
            self.last_activity = time.monotonic()
            return True
        except Exception:
            sock.close()
            return False

    @staticmethod
    def _validate_bitfield(value: Any) -> List[bool]:
        if not isinstance(value, list) or any(bit not in (0, 1, False, True) for bit in value):
            raise ValueError("BITFIELD không hợp lệ")
        return list(value)

    def attach_handshaken_socket(self, sock: socket.socket) -> None:
        """
        Gắn socket direct hoặc relay đã hoàn tất HANDSHAKE, bật TCP_NODELAY và nhận BITFIELD.

        Args:
            sock: Socket đã bắt tay thành công với peer từ xa.

        Returns:
            None.

        Raises:
            ValueError: Nếu thông điệp kế tiếp không phải BITFIELD hợp lệ.
        """
        enable_tcp_nodelay(sock)
        bitfield_msg = recv_msg(sock)
        if bitfield_msg.get("type") != MessageType.BITFIELD.value:
            raise ValueError("Không nhận được BITFIELD")
        self.bitfield = self._validate_bitfield(bitfield_msg.get("bitfield"))
        self.socket = sock
        self.last_activity = time.monotonic()

    def send(
        self,
        message: Dict[str, Any],
        sock: Optional[socket.socket] = None,
    ) -> bool:
        """Gửi một frame có lock để các message không bị trộn trên TCP."""
        target = sock or self.socket
        if target is None:
            return False
        with self._send_lock:
            sent = send_msg(target, message)
        if sent:
            self.last_activity = time.monotonic()
        return sent

    def exchange_pex(self, peers: List[Dict[str, Any]], my_port: int,
                     timeout: float = 3.0) -> Optional[List[Any]]:
        """
        Hỏi–đáp PEX trên kết nối này: gửi danh sách peer mình biết, chờ danh sách của bên kia.

        Các thông điệp điều khiển đến xen giữa (UNCHOKE, HAVE...) vẫn được xử lý như thường.
        Máy chạy bản cũ không hiểu PEX sẽ im lặng; khi đó chờ tối đa ``timeout`` giây.

        Returns:
            Danh sách ``peers`` bên kia gửi, hoặc ``None`` nếu không nhận được trả lời.
        """
        if self.socket is None or not self.send(create_pex_msg(peers, my_port)):
            return None
        deadline = time.monotonic() + timeout
        try:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self.socket.settimeout(remaining)
                message = self.receive()
                if not message:
                    return None
                if message.get("type") == MessageType.PEX.value:
                    peers_back = message.get("peers")
                    return peers_back if isinstance(peers_back, list) else None
        except (OSError, EOFError, ValueError):
            return None

    def send_interested(self) -> bool:
        """Báo cho Peer từ xa biết rằng ta đang cần nhận piece."""
        if self.is_interested:
            return True
        if not self.send(create_interested_msg()):
            return False
        self.is_interested = True
        return True

    def receive(self) -> Optional[Dict[str, Any]]:
        """Nhận message và cập nhật trạng thái CHOKE/UNCHOKE tương ứng."""
        if self.socket is None:
            return None

        # Ưu tiên message đã giữ lại từ lần đọc trước, tránh làm mất frame.
        if self.pending_message is not None:
            message = self.pending_message
            self.pending_message = None
        else:
            message = recv_msg(self.socket)
        if not message:
            return None

        self.last_activity = time.monotonic()
        message_type = message.get("type")
        if message_type == MessageType.CHOKE.value:
            self.is_choked = True
        elif message_type == MessageType.UNCHOKE.value:
            self.is_choked = False
        elif message_type == MessageType.HAVE.value:
            have_idx = message.get("piece_index")
            if isinstance(have_idx, int) and not isinstance(have_idx, bool):
                if 0 <= have_idx < len(self.bitfield):
                    self.bitfield[have_idx] = True
                if self.on_have is not None:
                    try:
                        self.on_have(self.remote_peer_id, have_idx)
                    except Exception:
                        pass
        return message

    def send_request(self, piece_index: int) -> bool:
        """
        Gửi một thông điệp REQUEST tới peer từ xa mà không chờ phản hồi.

        Args:
            piece_index: Chỉ số mảnh cần yêu cầu.

        Returns:
            True nếu frame REQUEST được gửi thành công, False nếu chưa có socket hoặc gửi lỗi.
        """
        if self.socket is None:
            return False
        return self.send(create_request_msg(piece_index))

    def receive_piece_or_control(self) -> Optional[Dict[str, Any]]:
        """
        Đọc frame phản hồi kế tiếp của REQUEST (PIECE, ERROR hoặc CHOKE).

        Bỏ qua các frame trung gian như KEEP_ALIVE, HAVE, UNCHOKE nhưng vẫn để
        ``self.receive()`` cập nhật bitfield và trạng thái choking.

        Args:
            Không có.

        Returns:
            Dict thông điệp PIECE/ERROR/CHOKE, hoặc None nếu mất kết nối.
        """
        while True:
            message = self.receive()
            if not message:
                return None
            message_type = message.get("type")
            if message_type in (
                MessageType.KEEP_ALIVE.value,
                MessageType.HAVE.value,
                MessageType.UNCHOKE.value,
            ):
                continue
            if message_type in (
                MessageType.PIECE.value,
                MessageType.ERROR.value,
                MessageType.CHOKE.value,
            ):
                return message
            # Tin lạ: bỏ qua để không làm lệch hàng đợi phản hồi kế tiếp.

    def request_piece(self, piece_index: int) -> Optional[Dict[str, Any]]:
        """
        Gửi REQUEST và đọc đến khi nhận đúng PIECE/ERROR của mảnh đó hoặc CHOKE.

        Args:
            piece_index: Chỉ số mảnh cần yêu cầu.

        Returns:
            Dict thông điệp PIECE/ERROR khớp ``piece_index``, CHOKE, hoặc None nếu lỗi.
        """
        if not self.send_request(piece_index):
            return None

        while True:
            message = self.receive_piece_or_control()
            if not message:
                return None
            if message.get("type") == MessageType.CHOKE.value:
                return message
            # Câu trả lời của một REQUEST cũ còn sót trong socket: bỏ qua, đọc tiếp.
            resp_idx = message.get("piece_index")
            if (
                not isinstance(resp_idx, int)
                or isinstance(resp_idx, bool)
                or resp_idx != piece_index
            ):
                continue
            return message

    def set_timeout(self, timeout: float) -> None:
        """Đặt timeout đọc/ghi cho socket hiện tại."""
        if self.socket is not None:
            self.socket.settimeout(timeout)

    def close(self) -> None:
        """Đóng socket an toàn và cho phép đối tượng được dọn dẹp nhiều lần."""
        if self.socket is not None:
            try:
                self.socket.close()
            except OSError:
                pass
            finally:
                self.socket = None
                self.is_choked = True
                self.is_interested = False
                self.pending_message = None
