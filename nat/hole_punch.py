"""
nat/hole_punch.py — Kỹ thuật UDP Hole Punching & NAT Traversal.

Chức năng:
  - UDPHolePuncher: Đục lỗ NAT bằng UDP probe/ack gói tin hai chiều đồng thời.
  - Hỗ trợ reverse connection và simultaneous connection attempt.
  - Phối hợp với TrackerSignalChannel để đồng bộ timing giữa 2 peer.

Cách hoạt động:
  1. Khi 2 peer nhận PUNCH_SIGNAL từ Tracker, cả hai đồng thời khởi chạy UDPHolePuncher.
  2. Mỗi bên gửi liên tục các gói UDP probe tới (public_ip, udp_port) của bên kia.
  3. Khi gói tin chạm vào NAT của đối phương, NAT mở outbound mapping.
  4. Gói tin tiếp theo đi xuyên qua thành công → 2 bên trao đổi ACK xác nhận đục lỗ thành công.

Mã hóa (tài liệu thiết kế, mục 5.2):
  - Mỗi lần mở app, HolePunchManager tạo một cặp khóa X25519 và dùng cho mọi lần đục lỗ.
  - Gói đục lỗ mang khóa công khai: P2P_PUNCH:<peer_id>:<pubkey> và P2P_ACK:<peer_id>:<pubkey>.
  - Đục lỗ thành công thì lưu UdpSession (khóa phiên) theo địa chỉ của bên kia; mọi gói
    dữ liệu UDP sau đó được mã hóa bằng khóa này (nat/udp_transfer.py).
  - Gói đục lỗ không có pubkey hợp lệ (máy bản cũ) bị bỏ qua: không lập đường UDP bản rõ.
"""

import time
import socket
import logging
import threading
import queue
import ipaddress
from typing import Optional, Tuple, Dict, Any

from nat.stun_client import _build_binding_request, _build_transaction_id, _parse_stun_response
from protocol.secure import UdpSession, new_keypair, _decode_public

logger = logging.getLogger(__name__)

# Tiêu đề gói tin probe và ack để đục lỗ NAT
PROBE_PREFIX = b"P2P_PUNCH:"
ACK_PREFIX   = b"P2P_ACK:"


def build_punch_packet(prefix: bytes, peer_id: str, pubkey_b64: str) -> bytes:
    """Gói đục lỗ: <tiền tố><peer_id>:<pubkey base64>."""
    return prefix + peer_id.encode("ascii") + b":" + pubkey_b64.encode("ascii")


def _valid_peer_id(raw: bytes) -> bool:
    return 1 <= len(raw) <= 64 and all(
        48 <= b <= 57 or 65 <= b <= 90 or 97 <= b <= 122 or b in (45, 95) for b in raw)


def parse_punch_packet(data: bytes) -> Optional[Tuple[bool, str, str]]:
    """Tách gói đục lỗ thành (là probe?, peer_id, pubkey); None nếu sai định dạng.

    peer_id chỉ gồm chữ, số, '-' và '_' nên dấu ':' cuối cùng luôn ngăn cách peer_id
    với pubkey. Gói kiểu cũ (không có pubkey) trả về None.
    """
    if data.startswith(PROBE_PREFIX):
        is_probe, rest = True, data[len(PROBE_PREFIX):]
    elif data.startswith(ACK_PREFIX):
        is_probe, rest = False, data[len(ACK_PREFIX):]
    else:
        return None
    peer_raw, sep, key_raw = rest.rpartition(b":")
    if not sep or not _valid_peer_id(peer_raw) or len(key_raw) != 44:
        return None
    try:
        pubkey = key_raw.decode("ascii")
        _decode_public(pubkey)
    except (UnicodeDecodeError, ValueError):
        return None
    return is_probe, peer_raw.decode("ascii"), pubkey


class UDPHolePuncher:
    """
    Thực hiện đục lỗ NAT qua UDP giữa máy cục bộ và peer từ xa.
    Dùng chung local_port mà STUN đã dùng để tận dụng NAT mapping hiện có.
    """

    def __init__(self, local_port: int, my_peer_id: str,
                 shared_socket: Optional[socket.socket] = None,
                 incoming: Optional[queue.Queue] = None,
                 private_key=None):
        self.local_port = local_port
        self.my_peer_id = my_peer_id
        self.shared_socket = shared_socket
        self.incoming = incoming
        self.last_target_addr: Optional[Tuple[str, int]] = None
        self.last_peer_pubkey: Optional[str] = None
        if private_key is None:  # puncher dùng độc lập (test): tự tạo khóa
            private_key, _ = new_keypair()
        self.private_key = private_key
        self.pubkey = UdpSession.public_b64(private_key)

    def punch(self, remote_ip: str, remote_udp_port: int,
              remote_peer_id: str = "", timeout: float = 3.0,
              candidates: Optional[list] = None) -> Tuple[bool, Optional[socket.socket]]:
        """
        Bắt đầu gửi các gói UDP probe dồn dập đến remote endpoint để mở lỗ NAT.
        Đồng thời lắng nghe phản hồi ACK từ remote peer.

        Args:
            remote_ip: IP public của peer đối diện (nhận từ STUN / Tracker).
            remote_udp_port: UDP port public của peer đối diện.
            remote_peer_id: ID của peer đối diện (để verify gói tin).
            timeout: Thời gian tối đa thử đục lỗ (giây).

        Returns:
            (success: bool, sock: Optional[socket.socket])
            Nếu thành công, trả về True và socket UDP đã thông suốt (có thể tiếp tục dùng).
        """
        if not remote_ip or not remote_udp_port:
            logger.warning("[UDPHolePuncher] Thiếu remote_ip hoặc remote_udp_port")
            return False, None

        sock = self.shared_socket
        owns_socket = sock is None
        if sock is None:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                sock.bind(("0.0.0.0", self.local_port))
            except OSError as e:
                logger.error(f"[UDPHolePuncher] Không thể bind UDP port {self.local_port}: {e}")
                sock.close()
                return False, None

        previous_timeout = sock.gettimeout()
        if self.incoming is None:
            sock.settimeout(0.08)  # chỉ puncher độc lập đọc trực tiếp từ socket

        probe_payload = build_punch_packet(PROBE_PREFIX, self.my_peer_id, self.pubkey)
        ack_payload   = build_punch_packet(ACK_PREFIX, self.my_peer_id, self.pubkey)
        remote_pubkey: Optional[str] = None  # khóa công khai nhận được đầu tiên của đối phương

        targets = [(remote_ip, remote_udp_port)]
        for candidate in (candidates or [])[:8]:
            try:
                ip = str(ipaddress.IPv4Address(candidate["ip"]))
                port = candidate["port"]
                if isinstance(port, int) and 1 <= port <= 65535 and (ip, port) not in targets:
                    targets.append((ip, port))
            except (KeyError, TypeError, ipaddress.AddressValueError):
                continue
        target_addr = targets[0]
        self.last_target_addr = None
        self.last_peer_pubkey = None
        deadline = time.time() + timeout

        got_peer_probe = False
        confirmed_ack = False
        keep_socket = False
        sent_probes = 0
        send_error = None

        logger.info(f"[UDPHolePuncher {self.my_peer_id}] Bắt đầu đục lỗ UDP tới {remote_ip}:{remote_udp_port}...")

        try:
            while time.time() < deadline:
                # 1. Bắn probe ra ngoài (tạo outbound mapping trên NAT của mình)
                try:
                    for address in targets:
                        sock.sendto(probe_payload, address)
                        sent_probes += 1
                    if got_peer_probe:
                        # Nếu đã thấy probe của đối phương, bắn thêm ACK dồn dập
                        sock.sendto(ack_payload, target_addr)
                except Exception as e:
                    send_error = e
                    logger.debug(f"[UDPHolePuncher] Lỗi gửi probe: {e}")

                # 2. Lắng nghe gói tin từ bên kia
                try:
                    if self.incoming is None:
                        data, addr = sock.recvfrom(512)
                    else:
                        data, addr = self.incoming.get(timeout=0.08)
                    if not data:
                        continue

                    # Chỉ nhận gói đục lỗ đúng định dạng mới, đúng peer_id và giữ nguyên
                    # một khóa công khai trong suốt lần đục lỗ này.
                    parsed = parse_punch_packet(data)
                    if parsed is None:
                        continue
                    is_probe, sender_id, sender_pubkey = parsed
                    if remote_peer_id and sender_id != remote_peer_id:
                        continue
                    if remote_pubkey is None:
                        remote_pubkey = sender_pubkey
                    elif sender_pubkey != remote_pubkey:
                        continue

                    if is_probe:
                        if not got_peer_probe:
                            logger.info(f"[UDPHolePuncher {self.my_peer_id}] Đã nhận probe UDP từ {addr}")
                        got_peer_probe = True
                        target_addr = addr  # peer có thể dùng port khác endpoint STUN dự đoán
                        if addr not in targets:
                            targets.append(addr)
                        # Gửi ACK phản hồi ngay lập tức
                        sock.sendto(ack_payload, target_addr)
                    else:
                        confirmed_ack = True
                        # Đối phương đã nhận được probe của mình và trả lời ACK
                        logger.info(f"[UDPHolePuncher {self.my_peer_id}] Đục lỗ UDP THÀNH CÔNG tới {addr}!")
                        sock.sendto(ack_payload, addr)
                        keep_socket = True
                        self.last_target_addr = addr
                        self.last_peer_pubkey = remote_pubkey
                        return True, sock

                except (socket.timeout, queue.Empty):
                    pass
                except Exception as e:
                    logger.debug(f"[UDPHolePuncher] Lỗi khi nhận: {e}")

                time.sleep(0.04)  # nghỉ nhẹ 40ms giữa các đợt bắn

            if got_peer_probe and not confirmed_ack:
                # Đã nhận được probe nhưng chưa nhận ACK (có thể ACK bị rớt trên mạng),
                # nhưng lỗ NAT 1 chiều đã mở, gửi thêm loạt ACK vét
                for _ in range(3):
                    sock.sendto(ack_payload, target_addr)
                logger.info(f"[UDPHolePuncher {self.my_peer_id}] Chỉ nhận được probe từ đối phương; chưa xác nhận đường UDP hai chiều")
                return False, None

            logger.warning(f"[UDPHolePuncher {self.my_peer_id}] Timeout đục lỗ UDP tới "
                           f"{remote_ip}:{remote_udp_port}; đã gửi {sent_probes} probe, "
                           f"không nhận được probe/ACK hợp lệ"
                           + (f"; lỗi gửi cuối: {send_error}" if send_error else ""))
            return False, None

        except Exception as e:
            logger.error(f"[UDPHolePuncher] Lỗi ngoại lệ trong quá trình punch: {e}")
            return False, None
        finally:
            if owns_socket:
                if not keep_socket:
                    sock.close()
            elif self.incoming is None:
                sock.settimeout(previous_timeout)


class HolePunchManager:
    """
    Quản lý điều phối Hole Punching cấp cao:
    - Tiếp nhận sự kiện PUNCH_SIGNAL từ Tracker.
    - Kích hoạt đục lỗ UDP và thử kết nối TCP hai chiều đồng thời (Simultaneous / Reverse connect).
    - Hỏi lại STUN định kỳ để giữ ánh xạ NAT và phát hiện máy vừa đổi mạng.
    """
    KEEPALIVE_INTERVAL = 15.0

    def __init__(self, my_peer_id: str, local_port: int):
        self.my_peer_id = my_peer_id
        self.local_port = local_port
        # Một cặp khóa X25519 cho mỗi lần mở app (tài liệu thiết kế, mục 5.2)
        self._udp_private, self.udp_pubkey = new_keypair()
        self.puncher = UDPHolePuncher(local_port=local_port, my_peer_id=my_peer_id,
                                      private_key=self._udp_private)
        self._socket_lock = threading.Lock()
        self._punch_lock = threading.Lock()
        self._shared_socket: Optional[socket.socket] = None
        self._keepalive_stop = threading.Event()
        self._keepalive_thread: Optional[threading.Thread] = None
        self._receive_thread: Optional[threading.Thread] = None
        self._inboxes: Dict[str, queue.Queue] = {}
        self._inboxes_lock = threading.Lock()
        self._logged_probes: set[str] = set()
        self._connected_endpoints: Dict[str, Tuple[str, int]] = {}
        self._last_heard: Dict[Tuple[str, int], float] = {}  # endpoint đã thông -> lần cuối có gói tới
        self._stun_transaction = b""
        self._sessions: Dict[Tuple[str, int], UdpSession] = {}
        # Khóa công khai của peer -> phiên. Giữ tới khi đóng app: đục lỗ lại với cùng cặp khóa mà đếm lại
        # từ 0 là dùng lại nonce AES-GCM, và bên kia sẽ bỏ gói vì tưởng bị phát lại.
        self._sessions_by_key: Dict[bytes, UdpSession] = {}
        self.on_data_packet = None
        self.on_stun_reply = None  # Nhận (ip, port) công khai sau mỗi lần STUN trả lời

    def set_socket(self, sock: socket.socket,
                   stun_server: Optional[Tuple[str, int]] = None) -> None:
        """Nhận socket đã dùng cho STUN; giữ ánh xạ UDP trong lúc chờ peer."""
        with self._socket_lock:
            self._shared_socket = sock
            self.puncher.shared_socket = sock
            sock.settimeout(0.2)
        self._keepalive_stop.clear()
        self._receive_thread = threading.Thread(
            target=self._receive_loop, daemon=True,
            name=f"udp-receive-{self.my_peer_id}",
        )
        self._receive_thread.start()
        if stun_server:
            self._keepalive_thread = threading.Thread(
                target=self._keepalive_loop, args=(stun_server,), daemon=True,
                name=f"udp-keepalive-{self.my_peer_id}",
            )
            self._keepalive_thread.start()

    def _receive_loop(self) -> None:
        """Luôn đọc UDP để tránh đầy hàng đợi và trả ACK cả lúc chưa punch."""
        ack = build_punch_packet(ACK_PREFIX, self.my_peer_id, self.udp_pubkey)
        while not self._keepalive_stop.is_set():
            sock = self._shared_socket
            if sock is None:
                return
            try:
                data, addr = sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                if self._keepalive_stop.is_set():
                    return
                if sock.fileno() == -1:
                    logger.warning(f"[HolePunchManager {self.my_peer_id}] Socket UDP đã đóng")
                    return
                # Windows báo ICMP port unreachable của gói đã gửi ngay tại đây; socket vẫn dùng được.
                time.sleep(0.05)
                continue

            with self._inboxes_lock:
                if addr in self._last_heard:
                    self._last_heard[addr] = time.monotonic()
            if not (data.startswith(PROBE_PREFIX) or data.startswith(ACK_PREFIX)):
                try:
                    if data[:2] == b"\x01\x01":  # STUN Binding Response
                        mapped = _parse_stun_response(data, self._stun_transaction)
                        if mapped and self.on_stun_reply is not None:
                            self.on_stun_reply(*mapped)
                    elif self.on_data_packet is not None:
                        self.on_data_packet(data, addr)
                except Exception as e:
                    logger.warning(f"[HolePunchManager] Gói dữ liệu UDP lỗi: {e}")
                continue
            parsed = parse_punch_packet(data)
            if parsed is None:
                continue  # gói đục lỗ kiểu cũ (không có pubkey) hoặc sai định dạng
            is_probe, peer_id, _ = parsed

            if is_probe:
                if peer_id not in self._logged_probes and len(self._logged_probes) < 64:
                    print(f"[HolePunchManager {self.my_peer_id}] Đã nhận probe UDP từ {peer_id} ({addr[0]}:{addr[1]})")
                    self._logged_probes.add(peer_id)
                try:
                    sock.sendto(ack, addr)
                except OSError:
                    continue

            with self._inboxes_lock:
                inbox = self._inboxes.get(peer_id)
                if inbox is not None:
                    try:
                        inbox.put_nowait((data, addr))
                    except queue.Full:
                        # Ưu tiên gói mới thay vì giữ probe cũ trong hàng đợi.
                        try:
                            inbox.get_nowait()
                            inbox.put_nowait((data, addr))
                        except queue.Empty:
                            pass

    def _keepalive_loop(self, stun_server: Tuple[str, int]) -> None:
        """Gửi gói STUN keepalive định kỳ để giữ ánh xạ UDP trên NAT và biết địa chỉ công khai hiện tại.

        Chỉ phân giải tên miền STUN một lần; chỉ thử phân giải lại nếu lần trước lỗi.

        Args:
            stun_server: Cặp ``(host, port)`` của máy chủ STUN.

        Returns:
            None.
        """
        server_addr: Optional[Tuple[str, int]] = None
        while not self._keepalive_stop.wait(self.KEEPALIVE_INTERVAL):
            try:
                if server_addr is None:
                    server_addr = (socket.gethostbyname(stun_server[0]), stun_server[1])
                self._stun_transaction = _build_transaction_id()
                request = _build_binding_request(self._stun_transaction)
                with self._socket_lock:
                    if self._shared_socket is None:
                        return
                    self._shared_socket.sendto(request, server_addr)
            except OSError as e:
                logger.warning(f"[HolePunchManager] UDP keepalive thất bại: {e}")

    def close(self) -> None:
        self._keepalive_stop.set()
        with self._socket_lock:
            if self._shared_socket:
                self._shared_socket.close()
                self._shared_socket = None
                self.puncher.shared_socket = None
        if self._keepalive_thread and self._keepalive_thread is not threading.current_thread():
            self._keepalive_thread.join(timeout=1.0)
        if self._receive_thread and self._receive_thread is not threading.current_thread():
            self._receive_thread.join(timeout=1.0)

    def get_endpoint(self, peer_id: str) -> Optional[Tuple[str, int]]:
        with self._inboxes_lock:
            return self._connected_endpoints.get(peer_id)

    def last_heard(self, peer_id: str) -> float:
        """Lần cuối (``time.monotonic``) có gói UDP từ peer đã đục lỗ; ``-inf`` nếu chưa có đường."""
        with self._inboxes_lock:
            return self._last_heard.get(self._connected_endpoints.get(peer_id), float("-inf"))

    def forget_endpoint(self, peer_id: str) -> None:
        """Bỏ đường UDP đã chết tới một peer để lần đục lỗ sau tìm lại từ đầu."""
        with self._inboxes_lock:
            addr = self._connected_endpoints.pop(peer_id, None)
            self._last_heard.pop(addr, None)
            self._sessions.pop(addr, None)

    def forget_all_endpoints(self) -> None:
        """Máy này vừa đổi địa chỉ nên mọi lỗ NAT đã đục đều không còn dùng được."""
        with self._inboxes_lock:
            self._connected_endpoints.clear()
            self._last_heard.clear()
            self._sessions.clear()

    def get_peer_id(self, addr: Tuple[str, int]) -> Optional[str]:
        """Tìm peer_id theo địa chỉ UDP đã đục lỗ thành công."""
        with self._inboxes_lock:
            return next((peer_id for peer_id, endpoint in self._connected_endpoints.items()
                         if endpoint == addr), None)

    def has_endpoint(self, addr: Tuple[str, int]) -> bool:
        with self._inboxes_lock:
            return addr in self._sessions

    def get_session(self, addr: Tuple[str, int]) -> Optional[UdpSession]:
        """Khóa phiên UDP với địa chỉ này; None nếu chưa đục lỗ thành công."""
        with self._inboxes_lock:
            return self._sessions.get(addr)

    def _store_session(self, peer_id: str, addr: Tuple[str, int], peer_pubkey: str) -> bool:
        try:
            session = UdpSession(self._udp_private, peer_pubkey, peer_id)
        except ValueError as e:
            logger.warning(f"[HolePunchManager {self.my_peer_id}] Khóa UDP của {peer_id} không hợp lệ: {e}")
            return False
        with self._inboxes_lock:
            old_addr = self._connected_endpoints.get(peer_id)
            if old_addr is not None and old_addr != addr:
                self._sessions.pop(old_addr, None)
                self._last_heard.pop(old_addr, None)
            self._connected_endpoints[peer_id] = addr
            self._last_heard[addr] = time.monotonic()
            self._sessions[addr] = self._sessions_by_key.setdefault(session.peer_pubkey, session)
        return True

    def handle_punch_signal(self, signal_msg: Dict[str, Any],
                            connect_tcp_callback=None) -> Dict[str, Any]:
        """
        Xử lý khi nhận được PUNCH_SIGNAL từ Tracker.

        Args:
            signal_msg: Dict chứa { peer_id, ip, udp_port, tcp_port } của đối phương.
            connect_tcp_callback: Hàm callback gọi để thử kết nối TCP (nếu có).

        Returns:
            Dict kết quả { "udp_success": bool, "tcp_connected": bool, "peer_id": str }
        """
        remote_peer_id = signal_msg.get("peer_id", "")
        remote_ip      = signal_msg.get("ip", "")
        remote_udp     = int(signal_msg.get("udp_port", 0) or 0)
        remote_tcp     = int(signal_msg.get("tcp_port", 0) or 0)

        result = {
            "peer_id": remote_peer_id,
            "udp_success": False,
            "tcp_connected": False,
        }

        # 1. Đục lỗ UDP: tuần tự hóa self.puncher bằng _punch_lock và không giữ _socket_lock khi chờ 5s.
        if remote_udp > 0:
            with self._punch_lock:
                with self._socket_lock:
                    has_shared = self._shared_socket is not None
                inbox = queue.Queue(maxsize=128) if has_shared else None
                if inbox is not None:
                    with self._inboxes_lock:
                        self._inboxes[remote_peer_id] = inbox
                    self.puncher.incoming = inbox
                try:
                    success, udp_sock = self.puncher.punch(
                        remote_ip=remote_ip,
                        remote_udp_port=remote_udp,
                        remote_peer_id=remote_peer_id,
                        timeout=5.0,
                        candidates=signal_msg.get("candidates", []),
                    )
                    # Đọc trạng thái puncher trong _punch_lock: luồng đục lỗ khác có thể ghi đè.
                    last_target = self.puncher.last_target_addr if success else None
                    last_pubkey = self.puncher.last_peer_pubkey if success else None
                finally:
                    self.puncher.incoming = None
                    if inbox is not None:
                        with self._inboxes_lock:
                            self._inboxes.pop(remote_peer_id, None)
            if success:
                # Chỉ coi là thành công khi có khóa công khai hợp lệ: không lập đường UDP bản rõ.
                # _store_session ghi cả _connected_endpoints và khóa phiên.
                success = bool(last_target and last_pubkey
                               and self._store_session(remote_peer_id, last_target, last_pubkey))
            result["udp_success"] = success
            if udp_sock is not None:
                with self._socket_lock:
                    is_shared = udp_sock is self._shared_socket
                if not is_shared:
                    try:
                        udp_sock.close()
                    except Exception:
                        pass

        # 2. Thử kết nối TCP tới đối phương (Reverse Connect / Simultaneous connect)
        if connect_tcp_callback and remote_tcp > 0:
            try:
                tcp_ok = connect_tcp_callback(remote_ip, remote_tcp, remote_peer_id)
                result["tcp_connected"] = bool(tcp_ok)
            except Exception as e:
                logger.debug(f"[HolePunchManager] Lỗi thử TCP connect: {e}")

        return result

