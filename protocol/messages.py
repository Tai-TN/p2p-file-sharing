import json
import socket
import struct
from enum import Enum
from typing import Dict, Any, List, Optional

MAX_MESSAGE_BYTES = 2 * 1024 * 1024
# Lý do RELAY_ERROR khi hết chỗ; bên tải dựa vào đúng chuỗi này để chờ thay vì báo hỏng.
RELAY_FULL_REASON = "Relay đã đạt giới hạn phiên"
BINARY_PIECE_TAG = 0x01
# Định dạng frame PIECE nhị phân: [4B msg_len][1B tag=0x01][4B piece_index][raw bytes]
_BINARY_PIECE_HEADER = struct.Struct(">IBI")
BINARY_BITFIELD_TAG = 0x02
# Chặn một frame nhỏ bắt bên nhận dựng danh sách khổng lồ; tương ứng file 1 TiB với mảnh 1 MiB.
MAX_PIECES = 1024 * 1024
# Định dạng nội dung BITFIELD: [1B tag=0x02][4B tổng số mảnh][1 bit/mảnh]
_BINARY_BITFIELD_HEADER = struct.Struct(">BI")

class MessageType(str, Enum):
    AUTH_CHALLENGE = "AUTH_CHALLENGE"
    AUTH_RESPONSE = "AUTH_RESPONSE"
    AUTH_OK = "AUTH_OK"
    # Tracker Messages
    ANNOUNCE = "ANNOUNCE"
    ANNOUNCE_RESPONSE = "ANNOUNCE_RESPONSE"
    GET_PEERS = "GET_PEERS"
    GET_PEERS_RESPONSE = "GET_PEERS_RESPONSE"

    # NAT Traversal — Signaling (persistent channel giữa peer và Tracker)
    SIGNAL_REGISTER = "SIGNAL_REGISTER"  # Peer đăng ký kênh signaling với Tracker
    SIGNAL_READY    = "SIGNAL_READY"     # Tracker xác nhận kênh đã sẵn sàng
    PUNCH_REQUEST   = "PUNCH_REQUEST"    # Peer A yêu cầu Tracker báo cho Peer B punch
    PUNCH_SIGNAL    = "PUNCH_SIGNAL"     # Tracker gửi thông tin endpoint để peer bắt đầu punch
    PUNCH_FAILED    = "PUNCH_FAILED"     # Target peer không online hoặc không hỗ trợ hole punch
    RELAY_OPEN      = "RELAY_OPEN"
    RELAY_INVITE    = "RELAY_INVITE"
    RELAY_JOIN      = "RELAY_JOIN"
    RELAY_READY     = "RELAY_READY"
    RELAY_ERROR     = "RELAY_ERROR"

    # Peer-to-Peer Messages
    HANDSHAKE = "HANDSHAKE"
    HANDSHAKE_RESPONSE = "HANDSHAKE_RESPONSE"
    BITFIELD = "BITFIELD"
    HAVE = "HAVE"
    REQUEST = "REQUEST"
    PIECE = "PIECE"
    KEEP_ALIVE = "KEEP_ALIVE"
    ERROR = "ERROR"
    CHOKE = "CHOKE"
    UNCHOKE = "UNCHOKE"
    INTERESTED = "INTERESTED"
    NOT_INTERESTED = "NOT_INTERESTED"
    PEX = "PEX"  # Trao đổi danh sách peer (Peer Exchange), hỏi–đáp trên kết nối riêng

def recv_exact(sock, num_bytes: int) -> bytes:
    """
    Hàm bổ trợ đọc chính xác N bytes từ TCP Socket.
    """
    buf = bytearray()
    while len(buf) < num_bytes:
        chunk = sock.recv(num_bytes - len(buf)) # Số byte còn thiếu vẫn cần nhận
        if not chunk:
            # Socket bị đóng hoặc hỏng kết nối khi chưa đọc đủ data
            raise EOFError("Socket đóng trước khi đọc đủ dữ liệu")
        buf.extend(chunk)
    return bytes(buf)

def enable_tcp_nodelay(sock: socket.socket) -> None:
    """
    Bật TCP_NODELAY trên socket để tắt thuật toán Nagle và giảm độ trễ gửi frame nhỏ.

    Bỏ qua lỗi trên các socket không hỗ trợ tùy chọn TCP (ví dụ AF_UNIX hoặc mock).

    Args:
        sock: Socket cần cấu hình TCP_NODELAY.

    Returns:
        None.
    """
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except (OSError, AttributeError):
        pass


def pack_bitfield(bits: List[bool]) -> bytes:
    """Nén danh sách bool thành 1 bit/mảnh; mảnh 0 là bit cao nhất của byte đầu tiên."""
    packed = bytearray((len(bits) + 7) // 8)
    for index, owned in enumerate(bits):
        if owned:
            packed[index // 8] |= 0b10000000 >> (index % 8)
    return bytes(packed)


def unpack_bitfield(data: bytes, count: int) -> List[bool]:
    """
    Giải nén ``count`` mảnh từ dữ liệu do ``pack_bitfield`` tạo ra.

    Raises:
        ValueError: Nếu số mảnh quá lớn, sai số byte hoặc có bit thừa khác 0.
    """
    if count > MAX_PIECES or len(data) != (count + 7) // 8:
        raise ValueError("Độ dài BITFIELD không hợp lệ")
    if count % 8 and data[-1] & (0xFF >> (count % 8)):
        raise ValueError("Bit thừa trong BITFIELD phải bằng 0")
    return [bool(data[index // 8] & (0b10000000 >> (index % 8))) for index in range(count)]


def encode_message_body(payload: Dict[str, Any]) -> bytes:
    """
    Đóng gói nội dung một thông điệp (chưa có 4 byte độ dài).

    PIECE có ``data`` dạng bytes → ``[0x01][4B piece_index][raw bytes]``; BITFIELD →
    ``[0x02][4B tổng số mảnh][1 bit/mảnh]``; các thông điệp khác → JSON UTF-8. Dùng chung
    cho kênh bản rõ (``send_msg``) và kênh mã hóa (``protocol/secure.py``) để hai kênh có
    cùng định dạng nội dung.

    Raises:
        ValueError: Nếu ``piece_index`` không hợp lệ, BITFIELD vượt MAX_PIECES mảnh hoặc
            nội dung vượt MAX_MESSAGE_BYTES.
    """
    if (
        payload.get("type") == MessageType.PIECE.value
        and isinstance(payload.get("data"), (bytes, bytearray))
    ):
        piece_index = payload.get("piece_index")
        if (
            not isinstance(piece_index, int)
            or isinstance(piece_index, bool)
            or not 0 <= piece_index <= 0xFFFFFFFF
        ):
            raise ValueError("piece_index phải là số nguyên 32-bit không âm")
        data = payload["data"]
        if 5 + len(data) > MAX_MESSAGE_BYTES:
            raise ValueError("Message vượt giới hạn 2 MiB")
        return _BINARY_PIECE_HEADER.pack(5 + len(data), BINARY_PIECE_TAG, piece_index)[4:] + bytes(data)
    if payload.get("type") == MessageType.BITFIELD.value:
        bits = payload["bitfield"]
        if len(bits) > MAX_PIECES:
            raise ValueError(f"BITFIELD vượt giới hạn {MAX_PIECES} mảnh")
        return _BINARY_BITFIELD_HEADER.pack(BINARY_BITFIELD_TAG, len(bits)) + pack_bitfield(bits)
    raw_json = json.dumps(payload).encode('utf-8')
    if not 0 < len(raw_json) <= MAX_MESSAGE_BYTES:
        raise ValueError("Message vượt giới hạn 2 MiB")
    return raw_json


def decode_message_body(raw: bytes) -> Dict[str, Any]:
    """
    Giải nội dung một thông điệp (đã bỏ 4 byte độ dài) thành từ điển.

    Byte đầu là ``BINARY_PIECE_TAG`` → frame PIECE nhị phân (``data`` kiểu bytes);
    ``BINARY_BITFIELD_TAG`` → frame BITFIELD (``bitfield`` là danh sách bool); còn lại là JSON UTF-8.

    Raises:
        ValueError: Nếu frame nhị phân không hợp lệ hoặc JSON lỗi.
    """
    if not raw:
        raise ValueError("Thông điệp rỗng")
    if raw[0] == BINARY_PIECE_TAG:
        # Frame nhị phân tối thiểu gồm 1 byte tag và 4 byte piece_index.
        if len(raw) < 5:
            raise ValueError("Frame PIECE nhị phân không hợp lệ")
        piece_index = struct.unpack_from(">I", raw, 1)[0]
        return {
            "type": MessageType.PIECE.value,
            "piece_index": piece_index,
            "data": raw[5:],
        }
    if raw[0] == BINARY_BITFIELD_TAG:
        if len(raw) < 5:
            raise ValueError("Frame BITFIELD nhị phân không hợp lệ")
        count = struct.unpack_from(">I", raw, 1)[0]
        return {
            "type": MessageType.BITFIELD.value,
            "bitfield": unpack_bitfield(raw[5:], count),
        }
    try:
        message = json.loads(raw.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("JSON không hợp lệ") from exc
    if not isinstance(message, dict):
        raise ValueError("Thông điệp JSON phải là object")
    return message


def send_msg(sock, payload: Dict[str, Any]) -> bool:
    """
    Gửi 1 thông điệp có Length-prefix framing 4 byte qua socket.

    Nếu là thông điệp PIECE với ``data`` dạng bytes/bytearray, hàm đóng gói nhị phân
    ``[4B len][0x01][4B piece_index][raw bytes]`` để tránh chi phí Base64; các thông
    điệp còn lại do ``encode_message_body`` đóng gói. Nếu ``sock`` là kênh mã hóa
    (``SecureChannel``), kênh đó tự đóng gói, mã hóa và gửi.

    Args:
        sock: Socket đích hỗ trợ ``sendall``, hoặc ``SecureChannel``.
        payload: Từ điển chứa nội dung thông điệp.

    Returns:
        True nếu gửi thành công.

    Raises:
        ValueError: Nếu ``piece_index`` không hợp lệ hoặc frame vượt quá MAX_MESSAGE_BYTES.
    """
    # Kênh đã mã hóa (protocol/secure.py) tự đóng khung và mã hóa.
    if getattr(type(sock), "IS_SECURE_CHANNEL", False):
        return sock.send_msg(payload)
    if (
        payload.get("type") == MessageType.PIECE.value
        and isinstance(payload.get("data"), (bytes, bytearray))
    ):
        piece_index = payload.get("piece_index")
        if (
            not isinstance(piece_index, int)
            or isinstance(piece_index, bool)
            or not 0 <= piece_index <= 0xFFFFFFFF
        ):
            raise ValueError("piece_index phải là số nguyên 32-bit không âm")
        data = payload["data"]
        msg_len = 5 + len(data)
        if msg_len > MAX_MESSAGE_BYTES:
            raise ValueError("Message vượt giới hạn 2 MiB")
        # Gửi tách header và payload để tránh cấp phát bản sao thêm cho mảnh 512 KiB;
        # các nơi gọi đều giữ lock gửi theo socket nên hai lệnh sendall không bị xen kẽ.
        sock.sendall(_BINARY_PIECE_HEADER.pack(msg_len, BINARY_PIECE_TAG, piece_index))
        if data:
            sock.sendall(data)
        return True

    raw_json = encode_message_body(payload)
    sock.sendall(struct.pack(">I", len(raw_json)) + raw_json)
    return True


def recv_msg(sock) -> Dict[str, Any]:
    """
    Nhận 1 thông điệp hoàn chỉnh từ socket theo Length-prefix framing 4 byte.

    Hỗ trợ đồng thời frame PIECE nhị phân (byte đầu là ``BINARY_PIECE_TAG``) và
    thông điệp JSON UTF-8 truyền thống để tương thích ngược. Nếu ``sock`` là kênh
    mã hóa, kênh đó tự nhận và giải mã.

    Args:
        sock: Socket nguồn hỗ trợ ``recv``, hoặc ``SecureChannel``.

    Returns:
        Từ điển thông điệp; với frame PIECE nhị phân, ``data`` có kiểu ``bytes``.

    Raises:
        EOFError: Nếu socket đóng trước khi nhận đủ dữ liệu.
        ValueError: Nếu độ dài không hợp lệ, frame nhị phân quá ngắn hoặc JSON lỗi.
    """
    if getattr(type(sock), "IS_SECURE_CHANNEL", False):
        return sock.recv_msg()
    length_prefix = recv_exact(sock, 4)
    msg_len = struct.unpack(">I", length_prefix)[0]
    if not 0 < msg_len <= MAX_MESSAGE_BYTES:
        raise ValueError("Message vượt giới hạn 2 MiB")
    return decode_message_body(recv_exact(sock, msg_len))

# --- CAC HAM TAO MESSAGE MAU (BUILDERS) ---

def create_announce_msg(info_hash: str, peer_id: str, port: int, ip: str = "",
                        event: str = "started", downloaded: int = 0, left: int = 0,
                        udp_port: int = 0, public_ip: str = "",
                        bad_peers: Optional[List[str]] = None,
                        name: str = "") -> Dict[str, Any]:
    """
    Tạo thông điệp ANNOUNCE gửi lên Tracker.

    Các trường mới cho NAT traversal:
      - udp_port:  UDP port đã được NAT map ra ngoài (lấy từ STUN). Peer khác
                   dùng trường này để thực hiện UDP hole punch.
      - public_ip: Public IP lấy từ STUN. Tracker ưu tiên dùng IP này thay vì
                   IP lấy từ TCP socket khi báo lại cho các peer khác.
                   Để trống nếu chưa chạy STUN.
      - name:      Tên file (không bắt buộc) để Tracker hiển thị trên giao diện quản trị.
    """
    return {
        "name": name,
        "type": MessageType.ANNOUNCE.value,
        "info_hash": info_hash,
        "peer_id": peer_id,
        "ip": ip,           # IP LAN tự báo — Tracker dùng làm fallback
        "port": port,       # TCP port lắng nghe (upload mảnh)
        "event": event,
        "downloaded": downloaded,
        "left": left,
        "udp_port": udp_port,   # UDP port đã STUN-mapped (0 = chưa có STUN)
        "public_ip": public_ip,  # Public IP từ STUN (rỗng = chưa có STUN)
        "bad_peers": bad_peers or [],
    }

def create_get_peers_msg(info_hash: str, peer_id: str) -> Dict[str, Any]:
    return {
        "type": MessageType.GET_PEERS.value,
        "info_hash": info_hash,
        "peer_id": peer_id
    }

def create_handshake_msg(info_hash: str, peer_id: str, pubkey: str = "",
                         plain: bool = False) -> Dict[str, Any]:
    """pubkey: khóa công khai X25519 (base64) để hai peer thỏa thuận khóa mã hóa.

    plain: máy này đã tắt mã hóa; chỉ bỏ mã hóa nếu HANDSHAKE_RESPONSE cũng có ``plain``.
    """
    msg = {
        "type": MessageType.HANDSHAKE.value,
        "info_hash": info_hash,
        "peer_id": peer_id
    }
    if pubkey:
        msg["pubkey"] = pubkey
    if plain:
        msg["plain"] = True
    return msg

def create_pex_msg(peers: list, port: int = 0) -> Dict[str, Any]:
    """
    Thông điệp PEX: danh sách peer mình biết trong cùng swarm.

    Args:
        peers: các mục ``{peer_id, ip, port, udp_port, public_ip, left}``.
        port: cổng TCP lắng nghe của bên gửi (0 nếu là thông điệp trả lời).
    """
    msg: Dict[str, Any] = {"type": MessageType.PEX.value, "peers": peers}
    if port:
        msg["port"] = port
    return msg

def create_bitfield_msg(bitfield: list) -> Dict[str, Any]:
    """
    bitfield: Danh sách các giá trị boolean hoặc 0/1 đại diện cho mảnh đã sở hữu.
    VD: [1, 1, 0, 1] nghĩa là có piece 0, 1, 3 và thiếu piece 2.
    """
    return {
        "type": MessageType.BITFIELD.value,
        "bitfield": bitfield
    }

def create_have_msg(piece_index: int) -> Dict[str, Any]:
    return {
        "type": MessageType.HAVE.value,
        "piece_index": piece_index
    }

def create_request_msg(piece_index: int) -> Dict[str, Any]:
    return {
        "type": MessageType.REQUEST.value,
        "piece_index": piece_index
    }

def create_piece_msg(piece_index: int, data_bytes: bytes) -> Dict[str, Any]:
    """
    Tạo thông điệp PIECE chứa dữ liệu nhị phân thô để ``send_msg`` đóng gói không qua Base64.

    Args:
        piece_index: Chỉ số mảnh cần gửi.
        data_bytes: Dữ liệu byte thô của mảnh.

    Returns:
        Từ điển thông điệp PIECE với trường ``data`` kiểu ``bytes``.
    """
    return {
        "type": MessageType.PIECE.value,
        "piece_index": piece_index,
        "data": bytes(data_bytes),
    }

def create_keepalive_msg() -> Dict[str, Any]:
    return {
        "type": MessageType.KEEP_ALIVE.value
    }

def create_choke_msg() -> Dict[str, Any]:
    return {"type": MessageType.CHOKE.value}

def create_unchoke_msg() -> Dict[str, Any]:
    return {"type": MessageType.UNCHOKE.value}

def create_interested_msg() -> Dict[str, Any]:
    return {"type": MessageType.INTERESTED.value}

def create_not_interested_msg() -> Dict[str, Any]:
    return {"type": MessageType.NOT_INTERESTED.value}


# ── NAT Traversal / Signaling message builders ────────────────────────────────

def create_signal_register_msg(peer_id: str, ip: str, udp_port: int,
                                tcp_port: int, candidates: list = None) -> Dict[str, Any]:
    """
    Peer gửi lên Tracker để mở kênh signaling persistent.
    - ip, udp_port: public endpoint từ STUN (dùng cho hole punch)
    - tcp_port: TCP port lắng nghe (dùng sau khi hole punch thành công)
    """
    return {
        "type":     MessageType.SIGNAL_REGISTER.value,
        "peer_id":  peer_id,
        "ip":       ip,
        "udp_port": udp_port,
        "tcp_port": tcp_port,
        "candidates": candidates or [],
    }


def create_punch_request_msg(target_peer_id: str) -> Dict[str, Any]:
    """
    Peer A gửi qua signal channel để yêu cầu Tracker báo Peer B cùng punch.
    Endpoint của A đã được lưu lúc SIGNAL_REGISTER → không cần gửi lại.
    """
    return {
        "type":           MessageType.PUNCH_REQUEST.value,
        "target_peer_id": target_peer_id,
    }


def create_punch_signal_msg(peer_id: str, ip: str, udp_port: int,
                             tcp_port: int, candidates: list = None) -> Dict[str, Any]:
    """
    Tracker gửi cho peer để thông báo: có peer khác muốn kết nối tới bạn.
    - peer_id: ID của bên kia (để leecher biết punch với ai)
    - ip, udp_port: public UDP endpoint của bên kia để gửi UDP probe
    - tcp_port: TCP port của bên kia (fallback kết nối sau hole punch)
    """
    return {
        "type":     MessageType.PUNCH_SIGNAL.value,
        "peer_id":  peer_id,
        "ip":       ip,
        "udp_port": udp_port,
        "tcp_port": tcp_port,
        "candidates": candidates or [],
    }


def create_punch_failed_msg(reason: str) -> Dict[str, Any]:
    """Tracker thông báo hole punch thất bại (peer target không hỗ trợ hoặc offline)."""
    return {
        "type":   MessageType.PUNCH_FAILED.value,
        "reason": reason,
    }
