"""Mã hóa kênh truyền peer–peer: X25519 (trao đổi khóa) + HKDF-SHA256 + AES-256-GCM.

Gồm hai phần:
  - SecureChannel: kết nối TCP trực tiếp và qua relay (tài liệu thiết kế, mục 4).
  - UdpSession: đường UDP sau khi đục lỗ NAT (tài liệu thiết kế, mục 5).

Luồng sử dụng (xem tài liệu thiết kế, mục 4):
  1. Bên chủ động kết nối tạo cặp khóa tạm bằng new_keypair() và gửi public key
     trong HANDSHAKE (trường "pubkey").
  2. Bên nhận kiểm tra pubkey, tạo cặp khóa của mình, trả public key trong
     HANDSHAKE_RESPONSE.
  3. Hai bên bọc socket bằng SecureChannel. Từ BITFIELD trở đi, send_msg/recv_msg
     tự mã hóa/giải mã khi được truyền SecureChannel thay cho socket thô.

Khung tin sau khi mã hóa:
    [4 byte độ dài = n + 16, big-endian] [n byte nội dung đã mã hóa] [16 byte thẻ xác thực]
  - Nội dung trước khi mã hóa có đúng định dạng của kênh bản rõ: JSON, PIECE nhị phân
    [0x01][4 byte piece_index][dữ liệu], hoặc BITFIELD [0x02][4 byte tổng số mảnh]
    [1 bit/mảnh] (protocol/messages.py, encode_message_body).
  - 4 byte độ dài là dữ liệu liên kết (AAD): sửa độ dài cũng bị phát hiện.
  - Nonce 12 byte = 4 byte 0 + bộ đếm 8 byte của chiều gửi; không gửi kèm.
  - Mỗi chiều dùng một khóa riêng nên không bao giờ trùng cặp (khóa, nonce).

Cần cài: pip install cryptography
"""

import base64
import struct
import threading
from typing import Any, Dict, Tuple

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey, X25519PublicKey
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from .messages import MAX_MESSAGE_BYTES, decode_message_body, encode_message_body, recv_exact

MAX_PLAINTEXT = MAX_MESSAGE_BYTES        # cùng giới hạn với send_msg/recv_msg
TAG_SIZE = 16
PUBKEY_SIZE = 32
PROTOCOL_LABEL = b"pbl4-p2p secure channel v1"


def _raw_public(private_key: X25519PrivateKey) -> bytes:
    return private_key.public_key().public_bytes(serialization.Encoding.Raw,
                                                 serialization.PublicFormat.Raw)


def new_keypair() -> Tuple[X25519PrivateKey, str]:
    """Tạo cặp khóa tạm cho một kết nối; trả về (private key, public key dạng base64)."""
    private_key = X25519PrivateKey.generate()
    return private_key, base64.b64encode(_raw_public(private_key)).decode("ascii")


def _decode_public(value: Any) -> bytes:
    """Kiểm tra pubkey nhận từ mạng: chuỗi base64 hợp lệ, giải ra đúng 32 byte."""
    if not isinstance(value, str) or not value:
        raise ValueError("Thiếu pubkey trong HANDSHAKE")
    try:
        raw = base64.b64decode(value, validate=True)
    except (ValueError, TypeError) as exc:
        raise ValueError("pubkey không phải base64 hợp lệ") from exc
    if len(raw) != PUBKEY_SIZE:
        raise ValueError("pubkey X25519 phải dài 32 byte")
    return raw


class SecureChannel:
    """Bọc một socket đã HANDSHAKE; send_msg/recv_msg sẽ tự mã hóa/giải mã.

    is_initiator=True cho bên chủ động kết nối (máy tải), False cho bên nhận (PeerNode).
    Mọi thao tác socket khác (settimeout, shutdown, close, fileno...) được chuyển
    thẳng xuống socket gốc.
    """

    IS_SECURE_CHANNEL = True  # send_msg/recv_msg nhận ra kênh mã hóa qua cờ này

    def __init__(self, sock, private_key: X25519PrivateKey, peer_pubkey_b64: Any,
                 info_hash: str, is_initiator: bool):
        peer_raw = _decode_public(peer_pubkey_b64)
        my_raw = _raw_public(private_key)
        shared = private_key.exchange(X25519PublicKey.from_public_bytes(peer_raw))
        if shared == bytes(32):
            raise ValueError("pubkey không hợp lệ")
        try:
            salt = bytes.fromhex(info_hash)
        except (TypeError, ValueError) as exc:
            raise ValueError("info_hash không hợp lệ") from exc

        # Gắn info_hash và cả hai public key vào khóa: đổi bất kỳ thứ nào thì khóa khác.
        init_pub, resp_pub = (my_raw, peer_raw) if is_initiator else (peer_raw, my_raw)
        key_material = HKDF(algorithm=hashes.SHA256(), length=64, salt=salt,
                            info=PROTOCOL_LABEL + init_pub + resp_pub).derive(shared)
        init_to_resp, resp_to_init = key_material[:32], key_material[32:]
        send_key, recv_key = ((init_to_resp, resp_to_init) if is_initiator
                              else (resp_to_init, init_to_resp))

        self.sock = sock
        self._send_aead = AESGCM(send_key)
        self._recv_aead = AESGCM(recv_key)
        self._send_counter = 0
        self._recv_counter = 0
        # Lấy số đếm, mã hóa và ghi socket phải là một thao tác liền để thứ tự nonce
        # khớp thứ tự byte trên đường truyền khi nhiều luồng cùng gửi.
        self._send_lock = threading.Lock()

    @staticmethod
    def _nonce(counter: int) -> bytes:
        return b"\x00\x00\x00\x00" + struct.pack(">Q", counter)

    def send_msg(self, payload: Dict[str, Any]) -> bool:
        plaintext = encode_message_body(payload)  # JSON hoặc PIECE nhị phân, như bản rõ
        with self._send_lock:
            header = struct.pack(">I", len(plaintext) + TAG_SIZE)
            ciphertext = self._send_aead.encrypt(self._nonce(self._send_counter), plaintext, header)
            self._send_counter += 1
            self.sock.sendall(header + ciphertext)
        return True

    def recv_msg(self) -> Dict[str, Any]:
        header = recv_exact(self.sock, 4)
        length = struct.unpack(">I", header)[0]
        if not TAG_SIZE < length <= MAX_PLAINTEXT + TAG_SIZE:
            raise ValueError("Khung mã hóa có độ dài không hợp lệ")
        ciphertext = recv_exact(self.sock, length)
        try:
            plaintext = self._recv_aead.decrypt(self._nonce(self._recv_counter), ciphertext, header)
        except InvalidTag as exc:
            raise ValueError("Dữ liệu bị sửa, bị phát lại hoặc sai khóa") from exc
        self._recv_counter += 1
        return decode_message_body(plaintext)

    def __getattr__(self, name):
        # Chỉ được gọi khi thuộc tính không có trên SecureChannel.
        if name == "sock":  # chưa khởi tạo xong: tránh đệ quy vô hạn
            raise AttributeError(name)
        return getattr(self.sock, name)


# ----------------------------------------------------------------------------- UDP
# Đường UDP (nat/udp_transfer.py) không có HANDSHAKE và gói tin có thể mất, trùng,
# đến sai thứ tự. Xem tài liệu thiết kế, mục 5.
#
# Gói UDP sau khi mã hóa:
#     [phần đầu 21 byte, để rõ, làm AAD] [bộ đếm 8 byte] [nội dung đã mã hóa] [thẻ 16 byte]
# Nonce GCM 12 byte = 4 byte 0 + bộ đếm 8 byte. Mỗi chiều có khóa riêng và bộ đếm riêng
# tăng dần, nên mỗi gói (kể cả gói gửi lại, gói SACK lặp) luôn có nonce mới. Bên nhận
# chống phát lại bằng cửa sổ trượt giống DTLS/IPsec (RFC 6347 mục 4.1.2.6, RFC 4303 mục 3.4.3).

UDP_SALT = b"P2PShare-UDP-v1"
UDP_LABEL = b"pbl4-p2p udp session v1"
UDP_HEADER_SIZE = 21          # "!4sB8sII": magic, loại gói, nonce yêu cầu, số mảnh, số gói
UDP_COUNTER_SIZE = 8
UDP_OVERHEAD = UDP_COUNTER_SIZE + TAG_SIZE   # số byte mã hóa thêm vào mỗi gói
UDP_REPLAY_WINDOW = 1024      # nhớ 1024 bộ đếm gần nhất để loại gói phát lại


class UdpSession:
    """Khóa phiên UDP giữa máy này và một peer đã đục lỗ thành công.

    - Không có bên chủ động: máy có public key nhỏ hơn (so theo byte) dùng nửa đầu
      kết quả HKDF làm khóa gửi, máy kia dùng nửa sau. Hai bên tự tính ra, không
      cần trao đổi thêm.
    - Nonce = 4 byte 0 + bộ đếm 8 byte của chiều gửi, gửi kèm ngay sau phần đầu gói.
      Bộ đếm không phụ thuộc định dạng gói, nên đúng với mọi loại gói (REQUEST, DATA,
      ACK, NAK, SACK) dù giao thức truyền thay đổi.
    - Phần đầu 21 byte để rõ và làm AAD: sửa bất kỳ byte nào cũng bị phát hiện.
    - Bên nhận loại gói có bộ đếm đã thấy hoặc cũ hơn cửa sổ 1024 gói (chống phát lại).
    """

    def __init__(self, private_key: X25519PrivateKey, peer_pubkey_b64: Any,
                 peer_id: str = ""):
        peer_raw = _decode_public(peer_pubkey_b64)
        my_raw = _raw_public(private_key)
        if peer_raw == my_raw:
            raise ValueError("pubkey trùng với khóa của chính mình (gói bị phản xạ)")
        shared = private_key.exchange(X25519PublicKey.from_public_bytes(peer_raw))
        if shared == bytes(32):
            raise ValueError("pubkey không hợp lệ")
        low, high = sorted((my_raw, peer_raw))
        key_material = HKDF(algorithm=hashes.SHA256(), length=64, salt=UDP_SALT,
                            info=UDP_LABEL + low + high).derive(shared)
        low_to_high, high_to_low = key_material[:32], key_material[32:]
        send_key, recv_key = ((low_to_high, high_to_low) if my_raw == low
                              else (high_to_low, low_to_high))
        self.peer_id = peer_id
        self.peer_pubkey = peer_raw
        self._send_aead = AESGCM(send_key)
        self._recv_aead = AESGCM(recv_key)
        self._send_counter = 0
        self._send_lock = threading.Lock()     # nhiều luồng upload/download cùng gửi
        self._recv_lock = threading.Lock()
        self._recv_highest = -1                # bộ đếm lớn nhất đã nhận hợp lệ
        self._recv_window = 0                  # bit k = đã nhận (highest - k)

    @staticmethod
    def public_b64(private_key: X25519PrivateKey) -> str:
        """Khóa công khai dạng base64 để gắn vào gói đục lỗ."""
        return base64.b64encode(_raw_public(private_key)).decode("ascii")

    @staticmethod
    def _nonce(counter_bytes: bytes) -> bytes:
        return b"\x00\x00\x00\x00" + counter_bytes

    def seal(self, header: bytes, plaintext: bytes) -> bytes:
        """Mã hóa nội dung gói; trả về bộ đếm + bản mã + thẻ (không gồm phần đầu)."""
        if len(header) != UDP_HEADER_SIZE:
            raise ValueError("Phần đầu gói UDP phải dài 21 byte")
        with self._send_lock:
            counter = self._send_counter
            self._send_counter += 1
        counter_bytes = counter.to_bytes(UDP_COUNTER_SIZE, "big")
        return counter_bytes + self._send_aead.encrypt(self._nonce(counter_bytes), plaintext, header)

    def open(self, header: bytes, body: bytes) -> bytes:
        """Giải mã nội dung gói; ValueError nếu gói bị sửa, sai khóa, phát lại hoặc sai định dạng."""
        if len(header) != UDP_HEADER_SIZE:
            raise ValueError("Phần đầu gói UDP phải dài 21 byte")
        if len(body) < UDP_OVERHEAD:
            raise ValueError("Gói UDP thiếu bộ đếm hoặc thẻ xác thực")
        counter_bytes, ciphertext = body[:UDP_COUNTER_SIZE], body[UDP_COUNTER_SIZE:]
        counter = int.from_bytes(counter_bytes, "big")
        with self._recv_lock:
            if counter <= self._recv_highest:
                age = self._recv_highest - counter
                if age >= UDP_REPLAY_WINDOW:
                    raise ValueError("Gói UDP quá cũ (ngoài cửa sổ chống phát lại)")
                if (self._recv_window >> age) & 1:
                    raise ValueError("Gói UDP bị phát lại")
            try:
                plaintext = self._recv_aead.decrypt(self._nonce(counter_bytes), ciphertext, header)
            except InvalidTag as exc:
                raise ValueError("Gói UDP bị sửa hoặc sai khóa") from exc
            # Chỉ cập nhật cửa sổ sau khi gói đã xác thực: gói giả không đẩy được cửa sổ.
            if counter > self._recv_highest:
                shift = counter - self._recv_highest
                self._recv_window = ((self._recv_window << shift) | 1) & ((1 << UDP_REPLAY_WINDOW) - 1)
                self._recv_highest = counter
            else:
                self._recv_window |= 1 << (self._recv_highest - counter)
        return plaintext
