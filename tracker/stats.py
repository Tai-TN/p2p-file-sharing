"""Thu thập số liệu của tracker để hiển thị trên terminal (chỉ đọc, không đổi trạng thái)."""

import ipaddress
import threading
import time
from collections import deque
from typing import Any, Dict, List, Optional

# Giới hạn số dòng trả về để một ảnh chụp luôn lọt khung thông điệp 2 MiB.
MAX_PEERS = 500
MAX_SWARMS = 100
MAX_PEERS_PER_SWARM = 10


class ByteMeter:
    """
    Đếm tổng số byte và tốc độ trung bình trong ``window`` giây gần nhất.

    Gộp mẫu theo từng giây nên bộ nhớ không tăng theo số gói. Không dùng lại
    ``peer.stats.RateMeter`` vì import gói ``peer`` sẽ kéo cả code client vào tracker.
    """

    def __init__(self, window: int = 5) -> None:
        self.window = window
        self.total = 0
        self._buckets: deque = deque()  # [giây, số byte]
        self._lock = threading.Lock()

    def add(self, byte_count: int, now: Optional[float] = None) -> None:
        second = int(time.monotonic() if now is None else now)
        with self._lock:
            self.total += byte_count
            if self._buckets and self._buckets[-1][0] == second:
                self._buckets[-1][1] += byte_count
            else:
                self._buckets.append([second, byte_count])
                self._trim(second)

    def rate(self, now: Optional[float] = None) -> float:
        second = int(time.monotonic() if now is None else now)
        with self._lock:
            self._trim(second)
            return sum(count for _, count in self._buckets) / self.window

    def _trim(self, second: int) -> None:
        while self._buckets and second - self._buckets[0][0] >= self.window:
            self._buckets.popleft()


def infer_nat_type(ip: str, udp_port: int, candidates: List[Dict[str, Any]]) -> str:
    """
    Suy ra NAT type cơ bản từ thông tin client đã gửi lúc SIGNAL_REGISTER.

    Returns:
        ``no_stun`` (client không lấy được địa chỉ UDP), ``symmetric`` (các STUN server
        thấy địa chỉ khác nhau), ``open`` (IP máy trùng public IP) hoặc ``unknown``
        (thường là cone, nhưng tracker không đủ dữ liệu để khẳng định).
    """
    if not udp_port:
        return "no_stun"
    if len({(c["ip"], c["port"]) for c in candidates if c["type"] == "srflx"}) > 1:
        return "symmetric"
    if any(c["type"] == "host" and c["ip"] == ip for c in candidates):
        return "open"
    return "unknown"


def _best_public_ip(source_ip: str, stun_ip: str) -> str:
    """Ưu tiên IP tracker thấy từ kết nối; nếu đó là IP nội bộ thì dùng IP do STUN báo."""
    try:
        if ipaddress.ip_address(source_ip).is_global:
            return source_ip
    except ValueError:
        pass
    return stun_ip or source_ip


def collect_stats(server) -> Dict[str, Any]:
    """Ảnh chụp số liệu của ``TrackerServer`` cho lệnh ``tracker_ctl.py``."""
    state = server.state.snapshot()
    signals = server.state.signal_snapshot()
    relay = server.relay.snapshot()
    names = {swarm["info_hash"]: swarm["name"] for swarm in state["swarms"]}

    peers: Dict[str, Dict[str, Any]] = {}

    def entry(peer_id: str) -> Dict[str, Any]:
        return peers.setdefault(peer_id, {
            "peer_id": peer_id, "public_ip": "", "lan_ip": "", "tcp_port": 0,
            "udp": "", "nat": "", "signal_seconds": None, "signal_idle": None,
            "seeding": 0, "leeching": 0, "last_seen_ago": None, "relay_bytes": 0, "relay_rate": 0.0,
        })

    for swarm in state["swarms"]:
        for p in swarm["peers"]:
            row = entry(p["peer_id"])
            row["public_ip"] = _best_public_ip(p["source_ip"], p["public_ip"])
            row["lan_ip"], row["tcp_port"] = p["ip"], p["port"]
            row["seeding" if p["is_seeder"] else "leeching"] += 1
            ago = row["last_seen_ago"]
            row["last_seen_ago"] = p["last_seen_ago"] if ago is None else min(ago, p["last_seen_ago"])

    for s in signals:
        row = entry(s["peer_id"])
        has_stun = bool(s["udp_port"])
        row["public_ip"] = _best_public_ip(s["source_ip"], s["ip"] if has_stun else "")
        row["udp"] = f"{s['ip']}:{s['udp_port']}" if has_stun else ""
        row["tcp_port"] = row["tcp_port"] or s["tcp_port"]
        row["nat"] = infer_nat_type(s["ip"], s["udp_port"], s["candidates"])
        row["signal_seconds"], row["signal_idle"] = s["connected_seconds"], s["idle_seconds"]

    for peer_id, total in relay["peer_bytes"].items():
        if peer_id in peers:
            peers[peer_id]["relay_bytes"] = total
    for session in relay["sessions"]:
        session["file"] = names.get(session["info_hash"], session["info_hash"][:8] + "...")
        for peer_id in (session["requester"], session["target"]):
            if peer_id in peers:
                peers[peer_id]["relay_rate"] += session["rate"]
    del relay["peer_bytes"]

    rows = sorted(peers.values(), key=lambda r: (r["signal_seconds"] is None, r["peer_id"]))
    return {
        "host": server.host,
        "port": server.port,
        "uptime": time.time() - server.start_time if server.start_time else 0.0,
        "peer_count": len(rows),
        "signal_count": len(signals),
        "swarm_count": len(state["swarms"]),
        "peers": rows[:MAX_PEERS],
        "swarms": [dict(swarm, peer_count=len(swarm["peers"]),
                        peers=[{k: p[k] for k in ("peer_id", "progress", "is_seeder", "reports")}
                               for p in swarm["peers"][:MAX_PEERS_PER_SWARM]])
                   for swarm in state["swarms"][:MAX_SWARMS]],
        "relay": relay,
        "punch": server.punch_snapshot(),
        "blocked_peer_ids": state["blocked_peer_ids"][:MAX_PEERS],
        "blocked_ips": state["blocked_ips"][:MAX_PEERS],
        "events": state["events"],
    }
