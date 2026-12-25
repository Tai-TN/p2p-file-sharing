"""Relay TCP có giới hạn tài nguyên cho hai peer sau NAT.

Sau RELAY_READY, hai socket dùng giao thức peer hiện có; tracker chỉ copy bytes.
"""

import hmac
import secrets
import socket
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Optional

from protocol.messages import RELAY_FULL_REASON, MessageType, enable_tcp_nodelay, send_msg

from .stats import ByteMeter


@dataclass
class _Session:
    requester: str
    target: str
    info_hash: str
    session_id: str
    join_token: str
    requester_sock: socket.socket
    target_sock: Optional[socket.socket] = None
    joined: threading.Event = field(default_factory=threading.Event)
    done: threading.Event = field(default_factory=threading.Event)
    finish_lock: threading.Lock = field(default_factory=threading.Lock)
    started_at: Optional[float] = None  # None = đang chờ target vào phiên
    meter: ByteMeter = field(default_factory=ByteMeter)


class RelayManager:
    JOIN_TIMEOUT = 15.0
    IDLE_TIMEOUT = 180.0
    MAX_SESSIONS = 32
    MAX_PER_PEER = 8
    MAX_TRACKED_PEERS = 1000  # Số peer được nhớ tổng băng thông relay

    def __init__(self, state):
        self.state = state
        self._sessions = {}
        self._lock = threading.Lock()
        self._meter = ByteMeter()  # Tổng byte đã chuyển của mọi phiên
        self._peer_bytes: OrderedDict = OrderedDict()  # peer_id -> byte của các phiên đã xong
        self._counts = {"opened": 0, "rejected": 0, "failed": 0}

    def _count(self, name: str) -> None:
        with self._lock:
            self._counts[name] += 1

    def _record_finished(self, session: _Session) -> None:
        """Cộng byte của phiên vừa xong vào tổng theo peer, bỏ peer cũ nhất khi quá nhiều."""
        if not session.meter.total:
            return
        with self._lock:
            for peer_id in (session.requester, session.target):
                self._peer_bytes[peer_id] = self._peer_bytes.pop(peer_id, 0) + session.meter.total
            while len(self._peer_bytes) > self.MAX_TRACKED_PEERS:
                self._peer_bytes.popitem(last=False)

    def snapshot(self) -> dict:
        """Số liệu relay hiện tại: các phiên, tốc độ, tổng byte và byte theo peer."""
        now = time.monotonic()
        with self._lock:
            sessions = list(self._sessions.values())
            peer_bytes = dict(self._peer_bytes)
            counts = dict(self._counts)
        rows = []
        for s in sessions:
            total = s.meter.total
            for peer_id in (s.requester, s.target):
                peer_bytes[peer_id] = peer_bytes.get(peer_id, 0) + total
            rows.append({
                "requester": s.requester, "target": s.target, "info_hash": s.info_hash,
                "seconds": None if s.started_at is None else now - s.started_at,
                "bytes": total, "rate": s.meter.rate(),
            })
        return {"sessions": rows, "max_sessions": self.MAX_SESSIONS, "rate": self._meter.rate(),
                "total_bytes": self._meter.total, "peer_bytes": peer_bytes, **counts}

    @staticmethod
    def _error(sock: socket.socket, reason: str) -> None:
        send_msg(sock, {"type": MessageType.RELAY_ERROR.value, "reason": reason})

    def open(self, sock: socket.socket, msg: dict) -> None:
        """
        Mở phiên relay cho requester, mời target tham gia rồi chuyển tiếp byte hai chiều.

        Args:
            sock: Socket TCP của peer yêu cầu mở relay.
            msg: Thông điệp RELAY_OPEN đã nhận từ requester.

        Returns:
            None.
        """
        requester = msg.get("peer_id")
        target = msg.get("target_peer_id")
        info_hash = msg.get("info_hash")
        if (not isinstance(requester, str) or not isinstance(target, str)
                or not isinstance(info_hash, str) or len(info_hash) != 64
                or requester == target or not self.state.has_peer(info_hash, requester)
                or not self.state.has_peer(info_hash, target)
                or not self.state.get_signal_info(target)):
            self._error(sock, "Peer hoặc swarm không hợp lệ / không trực tuyến")
            return
        session = _Session(requester, target, info_hash,
                           secrets.token_hex(16), secrets.token_hex(16), sock)
        rejected = False
        with self._lock:
            requester_count = sum(requester in (s.requester, s.target)
                                  for s in self._sessions.values())
            target_count = sum(target in (s.requester, s.target)
                               for s in self._sessions.values())
            if (len(self._sessions) >= self.MAX_SESSIONS
                    or requester_count >= self.MAX_PER_PEER
                    or target_count >= self.MAX_PER_PEER):
                rejected = True
            else:
                self._sessions[session.session_id] = session
        if rejected:
            self._count("rejected")
            self._error(sock, RELAY_FULL_REASON)
            return
        try:
            invite = {
                "type": MessageType.RELAY_INVITE.value,
                "session_id": session.session_id,
                "join_token": session.join_token,
                "info_hash": info_hash,
                "peer_id": requester,
            }
            if not self.state.deliver_signal(target, invite):
                self._count("failed")
                self._error(sock, "Không gửi được lời mời tới peer")
                return
            if not session.joined.wait(self.JOIN_TIMEOUT):
                self._count("failed")
                self._error(sock, "Hết hạn chờ peer vào relay")
                return
            target_sock = session.target_sock
            if target_sock is None:
                return
            enable_tcp_nodelay(sock)
            enable_tcp_nodelay(target_sock)
            ready = {"type": MessageType.RELAY_READY.value}
            if not send_msg(sock, ready) or not send_msg(target_sock, ready):
                return
            sock.settimeout(self.IDLE_TIMEOUT)
            target_sock.settimeout(self.IDLE_TIMEOUT)
            session.started_at = time.monotonic()
            self._count("opened")
            print(f"[Relay] {requester} ↔ {target} ({info_hash[:12]})")
            reverse = threading.Thread(target=self._pipe,
                                       args=(target_sock, sock, session), daemon=True)
            reverse.start()
            self._pipe(sock, target_sock, session)
            reverse.join(timeout=1.0)
        finally:
            self._finish(session)
            self._record_finished(session)

    def join(self, sock: socket.socket, msg: dict) -> None:
        peer_id = msg.get("peer_id")
        session_id = msg.get("session_id")
        token = msg.get("join_token")
        if not all(isinstance(value, str) and len(value) == 32
                   for value in (session_id, token)) or not isinstance(peer_id, str):
            self._error(sock, "Mã phiên không hợp lệ")
            return
        with self._lock:
            session = self._sessions.get(session_id)
            if (not session or session.done.is_set() or peer_id != session.target or session.target_sock is not None
                    or not hmac.compare_digest(token, session.join_token)):
                session = None
            else:
                session.target_sock = sock
                session.joined.set()
        if session is None:
            self._error(sock, "Mã phiên sai, đã dùng hoặc hết hạn")
            return
        session.done.wait()

    def _pipe(self, source: socket.socket, target: socket.socket, session: _Session) -> None:
        try:
            while not session.done.is_set():
                data = source.recv(64 * 1024)
                if not data:
                    break
                target.sendall(data)
                session.meter.add(len(data))
                self._meter.add(len(data))
        except OSError:
            pass
        finally:
            self._finish(session)

    def _finish(self, session: _Session) -> None:
        with session.finish_lock:
            if session.done.is_set():
                return
            session.done.set()
            session.joined.set()
        with self._lock:
            self._sessions.pop(session.session_id, None)
        for sock in (session.requester_sock, session.target_sock):
            if sock is not None:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                sock.close()

    def close(self) -> None:
        with self._lock:
            sessions = list(self._sessions.values())
        for session in sessions:
            self._finish(session)
