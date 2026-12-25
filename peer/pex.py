"""
PEX — Peer Exchange (việc 8A).

Hai peer kết nối được với nhau thì trao cho nhau danh sách peer mình biết trong cùng
swarm, nên vẫn tìm thêm nguồn được khi tracker chậm hoặc sập. Ý tưởng lấy từ BEP 11
(ut_pex) của BitTorrent; ở đây làm theo kiểu hỏi–đáp trên một kết nối TCP ngắn riêng:

    bên tải  → PEX {peers: [...], port: <cổng của mình>}
    bên kia  → PEX {peers: [...]}

Làm trên kết nối riêng (không chen vào luồng tải mảnh) vì PeerNode bản cũ lặng lẽ bỏ qua
loại thông điệp lạ: hỏi máy cũ chỉ mất một lần chờ ngắn, không làm treo phiên tải.
Thông điệp đi trong kênh đã mã hóa (sau HANDSHAKE), nên người nghe lén không thấy danh sách IP.

Chống lạm dụng:
  * tối đa ``MAX_PEX_PEERS`` peer mỗi thông điệp, dư thì bỏ cả thông điệp;
  * mỗi peer chỉ được hỏi tối đa một lần mỗi ``MIN_REQUEST_INTERVAL`` giây;
  * bỏ địa chỉ vô lý (0.0.0.0, multicast, broadcast, cổng ngoài 1–65535);
  * tổng số peer học qua PEX có trần ``MAX_LEARNED``; peer học qua PEX chỉ được
    chuyển tiếp cho người khác sau khi chính mình bắt tay thành công với nó.
"""
import ipaddress
import threading
import time
from typing import Any, Dict, List, Optional

MAX_PEX_PEERS = 50            # Số peer tối đa trong một thông điệp PEX
MAX_LEARNED = 200             # Số peer tối đa học được qua PEX cho một file
MIN_REQUEST_INTERVAL = 30.0   # Giây; một peer hỏi mình dày hơn mức này thì bị từ chối
EXCHANGE_INTERVAL = 60.0      # Giây; mình hỏi lại cùng một peer sau khoảng này
ENTRY_TTL = 600.0             # Giây; không thấy lại peer sau khoảng này thì quên
MAX_CONNECT_FAILS = 3         # Kết nối thất bại liên tiếp bao nhiêu lần thì bỏ peer học qua PEX

_FIELDS = ("peer_id", "ip", "port", "udp_port", "public_ip", "left")


def valid_peer_address(ip: Any, port: Any, allow_loopback: bool = True) -> bool:
    """Địa chỉ IPv4 + cổng TCP dùng được để kết nối."""
    if not isinstance(ip, str) or not isinstance(port, int) or isinstance(port, bool):
        return False
    if not 1 <= port <= 65535:
        return False
    try:
        addr = ipaddress.IPv4Address(ip)
    except ValueError:
        return False
    if addr.is_unspecified or addr.is_multicast or addr == ipaddress.IPv4Address("255.255.255.255"):
        return False
    if addr.is_loopback and not allow_loopback:
        return False
    return True


def clean_peer(raw: Any, allow_loopback: bool = True) -> Optional[Dict[str, Any]]:
    """Chuẩn hóa một mục peer nhận từ mạng; trả về None nếu không hợp lệ."""
    if not isinstance(raw, dict):
        return None
    peer_id = raw.get("peer_id")
    if not isinstance(peer_id, str) or not 0 < len(peer_id) <= 64:
        return None
    if not valid_peer_address(raw.get("ip"), raw.get("port"), allow_loopback):
        return None
    peer = {"peer_id": peer_id, "ip": raw["ip"], "port": raw["port"]}
    udp_port = raw.get("udp_port")
    if isinstance(udp_port, int) and not isinstance(udp_port, bool) and 0 <= udp_port <= 65535:
        peer["udp_port"] = udp_port
    public_ip = raw.get("public_ip")
    if isinstance(public_ip, str) and len(public_ip) <= 45:
        peer["public_ip"] = public_ip
    left = raw.get("left")
    if isinstance(left, int) and not isinstance(left, bool) and left >= 0:
        peer["left"] = left
    return peer


class PexManager:
    """
    Danh sách peer biết được cho một file, dùng chung giữa phía tải (TransferEngine)
    và phía phục vụ (PeerNode) của cùng một máy.
    """

    def __init__(self, my_peer_id: str, allow_loopback: bool = True):
        self.my_peer_id = my_peer_id
        self.allow_loopback = allow_loopback
        self._lock = threading.Lock()
        # peer_id → {"peer": dict, "source": tracker|pex|direct, "verified": bool,
        #             "seen": float, "fails": int}
        self._entries: Dict[str, Dict[str, Any]] = {}
        self._last_asked_by: Dict[str, float] = {}     # ai hỏi mình lần cuối khi nào
        self._last_asked: Dict[str, float] = {}        # mình hỏi ai lần cuối khi nào

    # ── Ghi nhận peer ─────────────────────────────────────────────────── #

    def _put(self, peer: Dict[str, Any], source: str, verified: bool) -> bool:
        """Thêm/cập nhật một peer đã chuẩn hóa. Trả về True nếu đây là peer mới."""
        peer_id = peer["peer_id"]
        if peer_id == self.my_peer_id:
            return False
        now = time.time()
        entry = self._entries.get(peer_id)
        if entry is None:
            if source == "pex" and sum(1 for e in self._entries.values()
                                       if e["source"] == "pex") >= MAX_LEARNED:
                return False
            self._entries[peer_id] = {"peer": peer, "source": source, "verified": verified,
                                      "seen": now, "fails": 0}
            return True
        if source != "pex" or entry["source"] == "pex":
            # Thông tin từ tracker/kết nối trực tiếp đáng tin hơn PEX: không để PEX ghi đè.
            entry["peer"] = {**entry["peer"], **peer}
        if source != "pex":
            entry["source"] = source
        entry["verified"] = entry["verified"] or verified
        entry["seen"] = now
        return False

    def add_from_tracker(self, peers: List[Dict[str, Any]]) -> None:
        with self._lock:
            for raw in peers:
                peer = clean_peer(raw, self.allow_loopback)
                if peer:
                    self._put(peer, "tracker", verified=True)

    def add_direct(self, raw: Dict[str, Any]) -> None:
        """Peer tự kết nối tới mình (biết IP thật từ socket)."""
        peer = clean_peer(raw, self.allow_loopback)
        if peer:
            with self._lock:
                self._put(peer, "direct", verified=True)

    def add_from_pex(self, peers: Any) -> int:
        """
        Nhận danh sách từ một thông điệp PEX. Thông điệp sai kiểu hoặc quá dài bị bỏ cả.

        Returns:
            Số peer mới học được.
        """
        if not isinstance(peers, list) or len(peers) > MAX_PEX_PEERS:
            return 0
        added = 0
        with self._lock:
            for raw in peers:
                peer = clean_peer(raw, self.allow_loopback)
                if peer and self._put(peer, "pex", verified=False):
                    added += 1
        return added

    def mark_connected(self, peer_id: str) -> None:
        """Mình bắt tay thành công với peer này: từ giờ được chuyển tiếp cho người khác."""
        with self._lock:
            entry = self._entries.get(peer_id)
            if entry:
                entry["verified"] = True
                entry["fails"] = 0
                entry["seen"] = time.time()

    def mark_failed(self, peer_id: str) -> None:
        """Kết nối tới peer thất bại; peer học qua PEX thất bại nhiều lần thì bị bỏ."""
        with self._lock:
            entry = self._entries.get(peer_id)
            if not entry:
                return
            entry["fails"] += 1
            if entry["source"] == "pex" and not entry["verified"] and entry["fails"] >= MAX_CONNECT_FAILS:
                del self._entries[peer_id]

    # ── Đọc danh sách ─────────────────────────────────────────────────── #

    def _expire(self) -> None:
        cutoff = time.time() - ENTRY_TTL
        for peer_id in [p for p, e in self._entries.items() if e["seen"] < cutoff]:
            del self._entries[peer_id]

    def known_peers(self) -> List[Dict[str, Any]]:
        """Mọi peer đang biết (để engine thử kết nối), peer từ tracker/trực tiếp đứng trước."""
        with self._lock:
            self._expire()
            entries = sorted(self._entries.values(),
                             key=lambda e: (e["source"] == "pex", -e["seen"]))
            return [dict(e["peer"], source=e["source"]) for e in entries]

    def peers_to_share(self, exclude: str = "") -> List[Dict[str, Any]]:
        """Tối đa ``MAX_PEX_PEERS`` peer đã xác minh, gần đây nhất trước, để gửi đi qua PEX."""
        with self._lock:
            self._expire()
            entries = sorted((e for p, e in self._entries.items() if e["verified"] and p != exclude),
                             key=lambda e: -e["seen"])
            return [{k: e["peer"][k] for k in _FIELDS if k in e["peer"]}
                    for e in entries[:MAX_PEX_PEERS]]

    def source_of(self, peer_id: str) -> Optional[str]:
        with self._lock:
            entry = self._entries.get(peer_id)
            return entry["source"] if entry else None

    # ── Giới hạn tần suất ─────────────────────────────────────────────── #

    def allow_request_from(self, peer_id: str) -> bool:
        """Peer khác hỏi mình: chỉ trả lời tối đa một lần mỗi ``MIN_REQUEST_INTERVAL`` giây."""
        now = time.monotonic()
        with self._lock:
            last = self._last_asked_by.get(peer_id)
            if last is not None and now - last < MIN_REQUEST_INTERVAL:
                return False
            self._last_asked_by[peer_id] = now
            return True

    def due_for_exchange(self, peer_id: str) -> bool:
        """Đã đến lúc mình hỏi lại ``peer_id`` chưa (và ghi nhận lần hỏi này)."""
        now = time.monotonic()
        with self._lock:
            last = self._last_asked.get(peer_id)
            if last is not None and now - last < EXCHANGE_INTERVAL:
                return False
            self._last_asked[peer_id] = now
            return True
