import hashlib
import json
import os
import secrets
import socket
import threading
import time
from typing import Callable, Dict, List, Optional, Set

from protocol.auth import connect_tracker
from protocol.messages import MessageType, create_get_peers_msg, recv_msg, send_msg, unpack_bitfield
from storage.metainfo import create_metainfo, save_metainfo, load_metainfo, validate_metainfo
from storage.piece_manager import PieceManager
from peer.peer_node import PeerNode
from peer.transfer_engine import TransferEngine
from nat.stun_client import STUNClient, NATInfo, NATType
from nat.signaling import TrackerSignalChannel
from nat.hole_punch import HolePunchManager
from nat.udp_transfer import MAX_WINDOW, MIN_WINDOW, UDPTransfer, WINDOW
from nat.relay import join_relay
from peer.tracker_pool import (SignalHub, Tracker, format_tracker, merge_trackers,
                               trackers_from_meta, trackers_listed_in_meta)


def get_local_ip() -> str:
    """Lấy IP thực của máy trong mạng LAN."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"


def check_tracker(host: str, port: int, timeout: float = 3.0) -> bool:
    """Gửi một GET_PEERS rỗng tới Tracker; True nếu Tracker trả lời đúng giao thức.

    Không chỉ mở rồi đóng cổng TCP: kiểu kiểm tra đó làm Tracker ghi lỗi
    "Socket đóng trước khi đọc đủ dữ liệu" mỗi lần, và không phát hiện được
    trường hợp sai bí mật chung hay cổng đó không phải Tracker.
    """
    try:
        with connect_tracker(host, port, timeout=timeout) as sock:
            sock.settimeout(timeout)
            # info_hash toàn số 0 không trùng file thật nên Tracker trả danh sách rỗng.
            if not send_msg(sock, create_get_peers_msg("0" * 64, "")):
                return False
            reply = recv_msg(sock)
            return reply.get("type") == MessageType.GET_PEERS_RESPONSE.value
    except (OSError, EOFError, ValueError, PermissionError, ConnectionError):
        return False


# Trạng thái nhiệm vụ dùng cho giao diện (khác với chuỗi "status" hiển thị ở CLI).
STATE_DOWNLOADING = "downloading"
STATE_PAUSED = "paused"
STATE_SEEDING = "seeding"
STATE_ERROR = "error"

# Giới hạn số ô vẽ bản đồ mảnh gửi qua JSON mỗi giây để giữ DOM và băng thông cục bộ nhẹ.
PIECE_MAP_MAX_CELLS = 200


def _encode_piece_map(bitfield: List[bool], in_flight: Set[int],
                      max_cells: int = PIECE_MAP_MAX_CELLS) -> str:
    """Mã hóa trạng thái từng mảnh thành chuỗi ngắn cho bản đồ mảnh trên giao diện.

    Quy ước ký tự: ``"1"`` đã có đủ, ``"2"`` đang tải, ``"3"`` có một phần (khi gộp ô),
    ``"0"`` còn thiếu.

    Args:
        bitfield: Danh sách boolean đánh dấu các mảnh đã xác minh SHA-256.
        in_flight: Tập chỉ số mảnh đang được tải về.
        max_cells: Số ô hiển thị tối đa (mặc định 200).

    Returns:
        Chuỗi ký tự trạng thái có độ dài ``min(len(bitfield), max_cells)``.
    """
    total = len(bitfield)
    if total == 0 or max_cells <= 0:
        return ""
    if total <= max_cells:
        return "".join(
            "1" if bitfield[i] else ("2" if i in in_flight else "0")
            for i in range(total)
        )
    # Gộp đều các mảnh liên tiếp vào max_cells ô; ưu tiên đánh dấu ô có mảnh đang tải.
    cells: List[str] = []
    for cell in range(max_cells):
        start = (cell * total) // max_cells
        end = ((cell + 1) * total) // max_cells
        owned = 0
        downloading = False
        for idx in range(start, end):
            if bitfield[idx]:
                owned += 1
            elif idx in in_flight:
                downloading = True
        span = end - start
        if owned == span:
            cells.append("1")
        elif downloading:
            cells.append("2")
        elif owned > 0:
            cells.append("3")
        else:
            cells.append("0")
    return "".join(cells)


def _format_nat_detail(nat_info: Optional[NATInfo]) -> Optional[Dict]:
    """Chuyển ``NATInfo`` thành từ điển gọn, an toàn JSON cho giao diện.

    Args:
        nat_info: Kết quả STUN hiện tại hoặc ``None``.

    Returns:
        Từ điển gồm ``public_ip``, ``public_port``, ``nat_type``, ``nat_label``,
        ``can_hole_punch``; trả ``None`` nếu chưa có thông tin NAT.
    """
    if nat_info is None:
        return None
    return {
        "public_ip": nat_info.public_ip,
        "public_port": nat_info.public_port,
        "nat_type": nat_info.nat_type.value,
        "nat_label": str(nat_info.nat_type),
        "can_hole_punch": nat_info.nat_type.can_hole_punch(),
    }


class P2PClient:
    """
    Kiến trúc bên trong:
    - 1 PeerNode duy nhất lắng nghe trên listen_port (đóng vai Server upload).
    - Nhiều TransferEngine chạy ngầm, mỗi engine phụ trách 1 file đang download.
    - 1 STUNClient chạy lúc start() để lấy public endpoint và NAT type;
      kết quả được chia sẻ cho mọi TransferEngine qua self.nat_info.
    """

    def __init__(self, peer_id: Optional[str] = None, listen_port: int = 6881,
                 tracker_host: str = "127.0.0.1", tracker_port: int = 8000,
                 advertise_ip: Optional[str] = None, transport: str = "auto",
                 udp_parallel: int = 4, udp_window: int = WINDOW,
                 regular_slots: int = 2, optimistic_slots: int = 1,
                 choking_interval: float = 20.0,
                 measurement_window: float = 30.0,
                 max_workers: int = 4,
                 backup_trackers: Optional[List[Tracker]] = None,
                 upload_rate_limit: Optional[float] = None,
                 encrypt: bool = True):
        """Khởi tạo cấu hình và các thành phần cốt lõi của P2PClient.

        Args:
            peer_id: Định danh peer (tự sinh nếu để trống).
            listen_port: Cổng TCP/UDP lắng nghe cục bộ.
            tracker_host: Địa chỉ Tracker.
            tracker_port: Cổng Tracker.
            advertise_ip: IPv4 công bố trực tiếp cho peer khác khi không dùng STUN.
            transport: Chế độ truyền (``auto``, ``tcp`` hoặc ``udp``).
            udp_parallel: Số mảnh UDP tải đồng thời (1–4).
            udp_window: Trần cửa sổ gói UDP mỗi mảnh (``MIN_WINDOW..MAX_WINDOW``); mức thực tế tự dò.
            regular_slots: Số slot unchoke thường xuyên.
            optimistic_slots: Số slot unchoke lạc quan.
            choking_interval: Chu kỳ cập nhật unchoke (giây).
            measurement_window: Cửa sổ đo tốc độ peer (giây).
            max_workers: Số peer tải cùng lúc cho mỗi file (chế độ tcp: số luồng tải).
            backup_trackers: Các tracker dự phòng ``[(host, port), ...]``; peer ANNOUNCE tới
                tất cả và giữ kênh signal tới tất cả, nên tracker chính sập vẫn chạy được.
            upload_rate_limit: Giới hạn tốc độ upload (byte/giây) cho TCP/Relay; ``None`` = không giới hạn.
            encrypt: False để bỏ mã hóa khi nối thẳng với peer cũng tắt; relay luôn mã hóa.

        Returns:
            None.
        """
        if transport not in ("auto", "tcp", "udp"):
            raise ValueError("transport phải là auto, tcp hoặc udp")
        if not isinstance(udp_parallel, int) or not 1 <= udp_parallel <= 4:
            raise ValueError("udp_parallel phải trong khoảng 1–4")
        if not isinstance(udp_window, int) or not MIN_WINDOW <= udp_window <= MAX_WINDOW:
            raise ValueError(f"udp_window phải trong khoảng {MIN_WINDOW}–{MAX_WINDOW}")
        if upload_rate_limit is not None and upload_rate_limit <= 0:
            raise ValueError("upload_rate_limit phải lớn hơn 0 hoặc None")
        self.transport = transport
        self.udp_parallel = udp_parallel
        self.encrypt = encrypt
        self.upload_rate_limit = float(upload_rate_limit) if upload_rate_limit is not None else None
        self.peer_id = peer_id or f"peer_{secrets.token_hex(8)}"
        self.listen_port = listen_port
        self.tracker_host = tracker_host
        self.tracker_port = tracker_port
        # Tracker chính đứng đầu, sau đó là các tracker dự phòng (bỏ trùng).
        self.trackers: List[Tracker] = merge_trackers([(tracker_host, tracker_port)],
                                                      backup_trackers or [])
        self.regular_slots = regular_slots
        self.optimistic_slots = optimistic_slots
        self.choking_interval = choking_interval
        self.measurement_window = measurement_window
        self.max_workers = max_workers  # Số peer (auto) hoặc số luồng (tcp) tải song song cho mỗi file.

        # Địa chỉ LAN mà peer khác dùng để kết nối tới máy này (fallback khi STUN thất bại).
        self._advertised = advertise_ip is not None
        self.my_ip = advertise_ip if advertise_ip is not None else get_local_ip()

        # PeerNode bind 0.0.0.0 → chấp nhận kết nối từ mọi interface
        # shortcut: upload_rate_limit hiện áp dụng cho TCP/Relay trong PeerNode, chưa giới hạn UDP trực tiếp.
        self.node = PeerNode(peer_id=self.peer_id, host="0.0.0.0", port=listen_port,
                             regular_slots=regular_slots,
                             optimistic_slots=optimistic_slots,
                             choking_interval=choking_interval,
                             measurement_window=measurement_window,
                             upload_rate_limit=self.upload_rate_limit,
                             encrypt=encrypt)

        # Kết quả STUN — None trước khi start() được gọi
        self.nat_info: Optional[NATInfo] = None
        # Kết quả lần bấm "Kiểm tra NAT" gần nhất (tách riêng để không làm sai endpoint đang chạy)
        self._last_nat_check: Optional[NATInfo] = None

        # Kênh signal persistent tới mọi tracker (SignalHub) — None cho đến khi start()
        self._signal_channel: Optional[SignalHub] = None

        # Trình quản lý đục lỗ NAT
        self._hole_punch_mgr = HolePunchManager(my_peer_id=self.peer_id, local_port=listen_port)
        self._hole_punch_mgr.on_stun_reply = self._on_stun_reply
        self._udp_transfer = (UDPTransfer(self._hole_punch_mgr,
                                          self.node.get_piece_manager, window=udp_window,
                                          encrypt=encrypt)
                              if transport in ("auto", "udp") else None)
        if self._udp_transfer is not None:
            self._udp_transfer.on_upload_stats = self._on_udp_upload
        self.udp_candidates: List[Dict] = []

        # Bảng nhiệm vụ: { info_hash: task_dict }
        self._tasks: Dict[str, Dict] = {}
        self._starting_downloads: set[str] = set()  # Đang chuẩn bị tải, chưa vào _tasks
        self._lock = threading.Lock()
        self._punch_active: set[str] = set()
        self._next_punch_signal: Dict[str, float] = {}
        self._relay_active: set[str] = set()
        self._relay_workers: set[threading.Thread] = set()
        self._relay_pending_sockets: set[socket.socket] = set()
        self._stopping = threading.Event()


    def start(self) -> None:
        """
        Mở cổng TCP, chạy STUN để xác định endpoint/loại NAT và mở kênh signaling.

        Args:
            Không có.

        Returns:
            None.
        """
        self.node.start_listening()
        # Cổng 0 trong test chọn cổng TCP tự động; dùng cổng thực cho ANNOUNCE/STUN.
        if self.listen_port == 0 and self.node.server_socket is not None:
            self.listen_port = self.node.server_socket.getsockname()[1]
            self._hole_punch_mgr.local_port = self.listen_port
            self._hole_punch_mgr.puncher.local_port = self.listen_port

        # Chạy STUN nhanh (quick mode) để lấy public IP:UDP_port
        # Không block lâu: dùng get_public_endpoint() thay vì get_nat_info() đầy đủ
        print(f"[P2PClient {self.peer_id}] Đang kiểm tra NAT qua STUN...")
        udp_sock = None
        try:
            stun = STUNClient(local_port=self.listen_port, timeout=3.0)
            udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            # Nâng bộ đệm UDP lên 4 MiB để hạn chế rớt gói khi cửa sổ gửi lớn.
            for opt in (socket.SO_RCVBUF, socket.SO_SNDBUF):
                try:
                    udp_sock.setsockopt(socket.SOL_SOCKET, opt, 4 * 1024 * 1024)
                except OSError:
                    pass
            udp_sock.bind(("0.0.0.0", self.listen_port))
            self.nat_info = stun.get_public_endpoint(udp_sock)
            if self.nat_info:
                if self.transport in ("auto", "udp"):
                    self.udp_candidates = stun.gather_candidates(udp_sock, self.nat_info)
                    print(f"[P2PClient {self.peer_id}] Ứng viên UDP: {self.udp_candidates}")
                    mappings = {(c["ip"], c["port"]) for c in self.udp_candidates
                                if c["type"] == "srflx"}
                    if len(mappings) > 1:
                        # Nhiều ánh xạ srflx khác nhau theo STUN server chứng tỏ NAT đối xứng.
                        self.nat_info.nat_type = NATType.SYMMETRIC
                        print(f"[P2PClient {self.peer_id}] Cảnh báo: NAT ánh xạ UDP "
                              "khác nhau theo máy STUN; đường trực tiếp có thể thất bại")
            if self.nat_info or self.transport == "auto":
                # Mở app lúc chưa có mạng thì vẫn hỏi lại STUN định kỳ, có mạng là dùng được UDP.
                self._hole_punch_mgr.set_socket(udp_sock, stun.last_server or stun.stun_servers[0])
                udp_sock = None  # manager sở hữu socket đến khi client dừng
        except Exception as e:
            print(f"[P2PClient {self.peer_id}] STUN thất bại ({e}) — tiếp tục với IP LAN")
            self.nat_info = None
        finally:
            if udp_sock is not None:
                udp_sock.close()

        if self.transport == "udp" and self.nat_info is None:
            self.node.stop()
            raise RuntimeError("Chế độ UDP cần STUN hoạt động để lấy địa chỉ ứng viên")

        print(f"[P2PClient {self.peer_id}] Đã khởi động")
        print(f"  IP LAN     : {self.my_ip}:{self.listen_port}")
        if self.nat_info:
            print(f"  Public IP  : {self.nat_info.public_ip}:{self.nat_info.public_port} (UDP/STUN)")
            print(f"  NAT type   : {self.nat_info.nat_type}")
        else:
            print(f"  Public IP  : (không lấy được — STUN thất bại)")
        print(f"  Tracker    : {', '.join(format_tracker(t) for t in self.trackers)}")

        # Relay cần signaling ngay cả khi UDP/STUN bị chặn. Mở kênh tới mọi tracker để
        # tracker chính sập thì các tracker khác vẫn chuyển tiếp đục lỗ / lời mời relay.
        self._signal_channel = SignalHub(self._make_signal_channel)
        self._signal_channel.ensure(self.trackers, wait=True)
        connected = self._signal_channel.connected_trackers()
        if connected:
            print(f"[P2PClient {self.peer_id}] Signal channel: sẵn sàng "
                  f"({', '.join(format_tracker(t) for t in connected)})")
        else:
            print(f"[P2PClient {self.peer_id}] Signal channel: đang thử kết nối lại")

    def _make_signal_channel(self, tracker: Tracker) -> TrackerSignalChannel:
        """Tạo một kênh signal tới ``tracker``; lời mời relay được gắn với đúng tracker đó."""
        channel = TrackerSignalChannel(
            tracker_host=tracker[0],
            tracker_port=tracker[1],
            peer_id=self.peer_id,
            ip=self.nat_info.public_ip if self.nat_info else self.my_ip,
            udp_port=self.nat_info.public_port if self.nat_info else 0,
            tcp_port=self.listen_port,
            candidates=self.udp_candidates,
        )
        channel.on_punch_signal = self._on_punch_signal
        channel.on_punch_failed = self._on_punch_failed
        channel.on_relay_invite = lambda msg, t=tracker: self._on_relay_invite(msg, t)
        return channel

    def stop(self) -> None:
        """Dừng tất cả engine, hủy đăng ký với Tracker, đóng kết nối."""
        self._stopping.set()
        with self._lock:
            snapshot = list(self._tasks.values())

        running = [t for t in snapshot if t.get("engine") is not None]
        for task in running:
            try:
                task["engine"].stop()
            except Exception:
                pass
        for task in running:
            thread = task.get("thread")
            if thread and thread is not threading.current_thread():
                thread.join(timeout=2.0)
        for task in running:
            if task.get("state") == STATE_PAUSED:
                continue  # Đã rời swarm lúc tạm dừng
            try:
                task["engine"]._announce_to_tracker(event="stopped")
            except Exception:
                pass

        # Đóng signal channel trước khi dừng node
        if self._signal_channel:
            try:
                self._signal_channel.stop()
            except Exception:
                pass
            self._signal_channel = None

        if self._udp_transfer:
            self._udp_transfer.close()
        self._hole_punch_mgr.close()
        with self._lock:
            pending = list(self._relay_pending_sockets)
        for sock in pending:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()
        self.node.stop()
        with self._lock:
            workers = list(self._relay_workers)
        for worker in workers:
            if worker is not threading.current_thread():
                worker.join(timeout=1.0)
        for task in snapshot:
            try:
                task["pm"].close()
            except Exception:
                pass
        print("[P2PClient] Đã dừng hoàn toàn.")

    # ── NAT traversal callbacks ───────────────────────────────────────────── #

    def _on_stun_reply(self, ip: str, port: int) -> None:
        """
        So địa chỉ STUN vừa trả về với địa chỉ đang công bố; khác tức là máy đã đổi mạng.

        Khi đó báo địa chỉ mới cho tracker và mọi file đang chạy. Được gọi từ luồng nhận UDP mỗi
        ``HolePunchManager.KEEPALIVE_INTERVAL`` giây nên không được chờ mạng.

        Args:
            ip: IP công khai hiện tại.
            port: Cổng UDP công khai hiện tại.

        Returns:
            None.
        """
        channel, old, local_ip = self._signal_channel, self.nat_info, get_local_ip()
        if channel is None or not 1 <= port <= 65535:
            return
        if old and (ip, port, local_ip) == (old.public_ip, old.public_port, old.local_ip):
            return
        # Kết luận về loại NAT chỉ đúng với mạng đã đo.
        nat_type = old.nat_type if old and (ip, local_ip) == (old.public_ip, old.local_ip) else NATType.UNKNOWN
        nat_info = NATInfo(ip, port, local_ip, self.listen_port, nat_type)
        with self._lock:
            self.nat_info = nat_info
            # Bỏ kết quả đo NAT cũ khi mạng vừa thay đổi để UI hiển thị đúng địa chỉ mới.
            if old and (ip, local_ip) != (old.public_ip, old.local_ip):
                self._last_nat_check = None
            if not self._advertised:
                self.my_ip = local_ip
            engines = [task["engine"] for task in self._tasks.values() if task.get("engine") is not None]
        self._hole_punch_mgr.forget_all_endpoints()
        for engine in engines:
            engine.nat_info, engine.my_ip = nat_info, self.my_ip
        self.udp_candidates = [{"ip": local_ip, "port": self.listen_port, "type": "host"},
                               {"ip": ip, "port": port, "type": "srflx"}]
        channel.update_endpoint(ip, port, self.udp_candidates)
        print(f"[P2PClient {self.peer_id}] Mạng đã đổi: địa chỉ mới {ip}:{port}, IP LAN {local_ip}")

    def _on_punch_signal(self, msg: dict) -> None:
        """
        Xử lý tín hiệu ``PUNCH_SIGNAL`` từ Tracker bằng cách đục lỗ UDP trên luồng nền.

        Args:
            msg: Thông điệp tín hiệu chứa ``peer_id``, ``ip``, ``udp_port``, ``tcp_port``.

        Returns:
            None.
        """
        peer_id  = msg.get("peer_id", "?")
        ip       = msg.get("ip", "?")
        udp_port = msg.get("udp_port", 0)
        tcp_port = msg.get("tcp_port", 0)
        now = time.monotonic()
        with self._lock:
            if peer_id in self._punch_active or now < self._next_punch_signal.get(peer_id, 0.0):
                return
            self._punch_active.add(peer_id)
            # Đồng bộ cooldown với TransferEngine.PUNCH_RETRY_INTERVAL.
            self._next_punch_signal[peer_id] = now + TransferEngine.PUNCH_RETRY_INTERVAL
        print(f"[P2PClient {self.peer_id}] PUNCH_SIGNAL: peer={peer_id} "
              f"UDP={ip}:{udp_port} TCP={tcp_port} → Bắt đầu đục lỗ...")

        def _punch_worker():
            try:
                # 1. Đục lỗ UDP
                res = self._hole_punch_mgr.handle_punch_signal(msg)
                if res.get("udp_success"):
                    print(f"[P2PClient {self.peer_id}] Đường UDP trực tiếp tới {peer_id} "
                          f"đã xác nhận: {self._hole_punch_mgr.get_endpoint(peer_id)}")

                # UDP hole punching không mở cổng TCP tương ứng.
            finally:
                with self._lock:
                    self._punch_active.discard(peer_id)

        t = threading.Thread(target=_punch_worker, daemon=True, name=f"punch-{peer_id}")
        t.start()

    def _on_udp_upload(self, stats: Dict) -> None:
        """Ghi nhận mảnh vừa gửi xong qua UDP; đường này không đi qua PeerNode như TCP và relay."""
        if stats["bytes"]:
            peer_id = self._hole_punch_mgr.get_peer_id(stats["addr"]) or stats["peer"]
            self.node.record_udp_upload(stats["info_hash"], peer_id, stats["addr"][0], stats["bytes"],
                                        stats["encrypted"])

    def _on_punch_failed(self, reason: str) -> None:
        """Callback khi Tracker báo hole punch thất bại."""
        print(f"[P2PClient {self.peer_id}] PUNCH_FAILED: {reason}")

    def _on_relay_invite(self, msg: dict, tracker: Optional[Tracker] = None) -> None:
        """Nhận lời mời relay; vào relay trên chính tracker đã gửi lời mời."""
        relay_host, relay_port = tracker or (self.tracker_host, self.tracker_port)
        session_id = msg.get("session_id")
        token = msg.get("join_token")
        info_hash = msg.get("info_hash")
        if (self._stopping.is_set() or not isinstance(session_id, str)
                or not isinstance(token, str) or not isinstance(info_hash, str)
                or self.node.get_piece_manager(info_hash) is None):
            return
        with self._lock:
            if session_id in self._relay_active:
                return
            self._relay_active.add(session_id)

        def worker():
            pending_sock = None
            def remember(sock):
                nonlocal pending_sock
                pending_sock = sock
                with self._lock:
                    self._relay_pending_sockets.add(sock)
            try:
                sock = join_relay(relay_host, relay_port,
                                  self.peer_id, session_id, token, on_socket=remember)
                with self._lock:
                    self._relay_pending_sockets.discard(sock)
                if self._stopping.is_set():
                    sock.close()
                    return
                print(f"[P2PClient {self.peer_id}] RELAY tới {msg.get('peer_id')} sẵn sàng")
                self.node.serve_socket(sock, (relay_host, relay_port), via_relay=True)
            except Exception as exc:
                if not self._stopping.is_set():
                    print(f"[P2PClient {self.peer_id}] Không vào được relay: {exc}")
            finally:
                with self._lock:
                    if pending_sock is not None:
                        self._relay_pending_sockets.discard(pending_sock)
                    self._relay_active.discard(session_id)
                    self._relay_workers.discard(threading.current_thread())

        thread = threading.Thread(target=worker, daemon=True, name=f"relay-{session_id[:8]}")
        with self._lock:
            self._relay_workers.add(thread)
        thread.start()

    # ── Chia sẻ file (Seeder)

    def share_file(self, source_file: str, meta_output_path: str,
                   progress_cb: Optional[Callable[[str, int, int], None]] = None) -> str:
        """
        Chia sẻ một file (hoặc cả thư mục) sẵn có lên mạng P2P và tự tạo ``.meta.json`` nếu chưa tồn tại.

        Khi vừa tạo mới ``.meta.json``, file nguồn đã được băm SHA-256 đầy đủ nên
        bỏ qua bước kiểm tra lặp lại; khi dùng lại ``.meta.json`` có sẵn vẫn xác minh
        toàn bộ mảnh trên đĩa.

        Args:
            source_file: Đường dẫn tới file nguồn cần chia sẻ.
            meta_output_path: Đường dẫn lưu hoặc đọc file ``.meta.json``.
            progress_cb: Hàm callback ``(stage, done, total)`` cho tiến độ ``hash`` / ``verify``.

        Returns:
            Chuỗi ``info_hash`` của file vừa đăng ký chia sẻ.
        """
        if not os.path.exists(source_file):
            raise FileNotFoundError(f"File không tồn tại: {source_file}")

        def stage_cb(stage: str):
            if progress_cb is None:
                return None
            return lambda done, total: progress_cb(stage, done, total)

        # Tạo hoặc load metadata; ghi nhớ cờ tạo mới trước khi ghi file .meta.json.
        os.makedirs(os.path.dirname(os.path.abspath(meta_output_path)), exist_ok=True)
        created_meta = not os.path.exists(meta_output_path)
        if created_meta:
            print(f"[P2PClient] Đang tạo metadata (tính SHA-256)...")
            meta = create_metainfo(
                source_file,
                tracker_url=f"{self.tracker_host}:{self.tracker_port}",
                on_progress=stage_cb("hash"),
            )
            if len(self.trackers) > 1:
                # Danh sách tracker nằm ngoài "info" nên không làm đổi info_hash.
                meta["trackers"] = [format_tracker(t) for t in self.trackers]
            save_metainfo(meta, meta_output_path)
            print(f"[P2PClient] Đã tạo metadata: {os.path.basename(meta_output_path)}")
        else:
            meta = load_metainfo(meta_output_path)

        info_hash = meta["info_hash"]

        # Kiểm tra đã share file này chưa
        with self._lock:
            if info_hash in self._tasks:
                print(f"[P2PClient] '{meta['info']['name']}' đã được đăng ký rồi.")
                return info_hash

        pm = PieceManager(source_file, meta)

        # File vừa được hash khi tạo metadata nên không cần đọc và hash lại lần hai.
        if created_meta:
            pm.mark_all_pieces_valid()
            verify_cb = stage_cb("verify")
            if verify_cb:
                verify_cb(pm.num_pieces, pm.num_pieces)
        else:
            print(f"  Đang kiểm tra tính toàn vẹn file (SHA-256)...")
            pm.verify_all_pieces(on_progress=stage_cb("verify"))
        if not pm.is_complete():
            raise ValueError("File nguồn không đầy đủ hoặc bị hỏng SHA-256!")

        # Đăng ký vào PeerNode → các Peer khác có thể xin mảnh
        self.node.add_file(info_hash, pm)

        # Seeder cũng cần heartbeat để không hết hạn trên tracker.
        engine = self._new_engine(pm)
        try:
            engine.start_announcing(peer_node=self.node)
        except Exception:
            self.node.remove_file(info_hash)
            pm.close()
            raise

        with self._lock:
            self._tasks[info_hash] = {
                "name": meta["info"]["name"],
                "pm": pm,
                "engine": engine,
                "type": "Share",
                "status": "Seeding",
                "state": STATE_SEEDING,
                "meta_path": os.path.abspath(meta_output_path),
                "file_path": os.path.abspath(source_file),
            }

        print(f"[P2PClient] Đang Seed: {meta['info']['name']}")
        return info_hash

    # ── Tải file (Leecher)
    def download_file(self, meta_file_path: str, download_dir: str, start_paused: bool = False) -> str:
        """
        Tải một file từ mạng P2P dựa vào file .meta.json.Tiến trình tải chạy ngầm trên background thread.Trả về info_hash của file.
        start_paused=True: chỉ thêm vào danh sách ở trạng thái Tạm dừng (dùng khi mở lại app).
        """
        if not os.path.exists(meta_file_path):
            raise FileNotFoundError(f"File metadata không tồn tại: {meta_file_path}")

        meta = load_metainfo(meta_file_path)
        info_hash = meta["info_hash"]
        file_name = meta["info"]["name"]

        # Kiểm tra đã có nhiệm vụ này chưa
        with self._lock:
            if info_hash in self._tasks or info_hash in self._starting_downloads:
                print(f"[P2PClient] Nhiệm vụ '{file_name}' đã tồn tại!")
                return info_hash
            # Giữ chỗ ngay trong lock: lệnh thứ hai (bấm đúp nút Tải) không tạo thêm lượt tải.
            self._starting_downloads.add(info_hash)

        try:
            os.makedirs(download_dir, exist_ok=True)
            download_path = os.path.join(download_dir, file_name)
            is_folder = "files" in meta["info"]
            if is_folder and os.path.isfile(download_path):
                raise ValueError(f"Đã có một tệp tên '{file_name}' ở nơi lưu, không tạo được thư mục cùng tên.")
            if not is_folder and os.path.isdir(download_path):
                raise ValueError(f"Đã có một thư mục tên '{file_name}' ở nơi lưu.")

            pm = PieceManager(download_path, meta)

            with self._lock:
                self._tasks[info_hash] = {
                    "name": file_name,
                    "pm": pm,
                    "engine": None,
                    "type": "Download",
                    "status": "Downloading...",
                    "state": STATE_DOWNLOADING,
                    "meta_path": os.path.abspath(meta_file_path),
                    "file_path": os.path.abspath(download_path),
                }
                if start_paused:
                    self._tasks[info_hash]["state"] = STATE_PAUSED
                    self._tasks[info_hash]["status"] = "Tạm dừng"
        finally:
            with self._lock:
                self._starting_downloads.discard(info_hash)

        if start_paused:
            return info_hash
        self._start_download_engine(info_hash)
        print(f"[P2PClient] Đã khởi động tải ngầm: {file_name}")
        return info_hash

    def add_trackers(self, trackers: List[Tracker]) -> List[Tracker]:
        """
        Thêm tracker dự phòng (bỏ trùng, tối đa ``MAX_TRACKERS`` kể cả tracker chính) và
        mở kênh signal tới chúng ngay.

        Returns:
            Các tracker thực sự được thêm mới.
        """
        before = list(self.trackers)
        self.trackers = merge_trackers(before, trackers)
        added = [t for t in self.trackers if t not in before]
        if added and self._signal_channel is not None:
            self._signal_channel.ensure(added)
        return added

    def learn_trackers_from_meta(self, meta: Dict) -> List[Tracker]:
        """Tự học tracker dự phòng từ danh sách ``trackers`` của một meta vừa mở để tải."""
        added = self.add_trackers(trackers_listed_in_meta(meta))
        if added:
            print(f"[P2PClient {self.peer_id}] Đã thêm tracker dự phòng từ file meta: "
                  f"{', '.join(format_tracker(t) for t in added)}")
        return added

    def _trackers_for(self, meta: Dict) -> List[Tracker]:
        """Tracker dùng cho một file: tracker của máy này trước, rồi tracker ghi trong meta."""
        return merge_trackers(self.trackers, trackers_from_meta(meta))

    def _new_engine(self, pm: PieceManager) -> TransferEngine:
        trackers = self._trackers_for(pm.metainfo)
        if self._signal_channel is not None:
            # Peer chia sẻ file này có thể chỉ nối vào tracker ghi trong meta.
            self._signal_channel.ensure(trackers)
        return TransferEngine(
            peer_id=self.peer_id,
            tracker_host=self.tracker_host,
            tracker_port=self.tracker_port,
            listen_port=self.listen_port,
            piece_manager=pm,
            max_workers=self.max_workers,
            my_ip=self.my_ip,
            nat_info=self.nat_info,   # public endpoint từ STUN
            signal_channel=self._signal_channel,
            transport=self.transport,
            udp_transfer=self._udp_transfer,
            udp_parallel=self.udp_parallel,
            trackers=trackers,
            pex=self.node.pex_for(pm.metainfo["info_hash"]),
            encrypt=self.encrypt,
        )

    def _start_download_engine(self, info_hash: str) -> None:
        """Tạo engine mới cho nhiệm vụ tải và chạy nó trên luồng ngầm."""
        with self._lock:
            task = self._tasks[info_hash]
            pm: PieceManager = task["pm"]
            engine = self._new_engine(pm)
            task["engine"] = engine
            task["state"] = STATE_DOWNLOADING
            task["status"] = "Downloading..."
            task.pop("error", None)

        # Đăng ký vào PeerNode ngay — vừa tải vừa upload những mảnh đã có
        self.node.add_file(info_hash, pm)

        t = threading.Thread(
            target=self._download_worker,
            args=(info_hash, engine),
            daemon=True,
        )
        with self._lock:
            task["thread"] = t
        t.start()

    def _download_worker(self, info_hash: str, engine: TransferEngine) -> None:
        """Luồng ngầm chạy TransferEngine cho đến khi tải xong, rồi chuyển sang Seeding."""
        try:
            success = engine.start_download(peer_node=self.node)
            with self._lock:
                task = self._tasks.get(info_hash)
                # Engine cũ (đã bị tạm dừng / thay thế) không được ghi đè trạng thái.
                if task is None or task["engine"] is not engine:
                    return
                if success:
                    task["status"] = "Seeding (Hoàn tất)"
                    task["state"] = STATE_SEEDING
                elif task["state"] != STATE_PAUSED:
                    task["status"] = "Thất bại / Đã dừng"
                    task["state"] = STATE_ERROR
        except Exception as e:
            print(f"[P2PClient {self.peer_id}] Lỗi tải file: {e}")
            with self._lock:
                task = self._tasks.get(info_hash)
                if task is not None and task["engine"] is engine and task["state"] != STATE_PAUSED:
                    task["status"] = f"Lỗi: {e}"
                    task["state"] = STATE_ERROR
                    task["error"] = str(e)

    # ── Điều khiển nhiệm vụ (dùng cho giao diện)

    @staticmethod
    def _stop_engine(engine: TransferEngine, thread: Optional[threading.Thread]) -> None:
        """Dừng engine trước (để heartbeat không đăng ký lại), rồi mới báo rời swarm."""
        engine.stop()
        if thread and thread is not threading.current_thread():
            thread.join(timeout=2.0)
        try:
            engine._announce_to_tracker(event="stopped")
        except Exception:
            pass

    def pause_task(self, info_hash: str) -> bool:
        """Tạm dừng một file đang tải: dừng engine, rời swarm, giữ tiến độ trong .progress.json."""
        with self._lock:
            task = self._tasks.get(info_hash)
            if task is None or task["type"] != "Download" or task["state"] != STATE_DOWNLOADING:
                return False
            task["state"] = STATE_PAUSED
            task["status"] = "Tạm dừng"
            engine: TransferEngine = task["engine"]
            thread = task.get("thread")

        self._stop_engine(engine, thread)  # stop() tự lưu bitfield ra file progress
        self.node.remove_file(info_hash)
        print(f"[P2PClient] Đã tạm dừng: {task['name']}")
        return True

    def resume_task(self, info_hash: str) -> bool:
        """Tiếp tục tải một file đã tạm dừng (hoặc bị lỗi)."""
        with self._lock:
            task = self._tasks.get(info_hash)
            if task is None or task["type"] != "Download" or task["state"] not in (STATE_PAUSED, STATE_ERROR):
                return False
            old_engine = task.get("engine")
            old_thread = task.get("thread")
        if old_engine is not None and task["state"] == STATE_ERROR:
            # Engine lỗi có thể vẫn còn heartbeat chạy; dọn trước khi tạo engine mới.
            self._stop_engine(old_engine, old_thread)
        self._start_download_engine(info_hash)
        print(f"[P2PClient] Tiếp tục tải: {task['name']}")
        return True

    def remove_task(self, info_hash: str, delete_file: bool = False) -> bool:
        """
        Gỡ một file khỏi danh sách: rời swarm và ngừng chia sẻ.
        delete_file=True chỉ áp dụng cho file đang tải dở: xóa luôn dữ liệu và file progress.
        """
        with self._lock:
            task = self._tasks.pop(info_hash, None)
        if task is None:
            return False

        engine: Optional[TransferEngine] = task.get("engine")
        if engine is not None:
            if task["state"] == STATE_PAUSED:
                engine.stop()
            else:
                self._stop_engine(engine, task.get("thread"))
        self.node.remove_file(info_hash)
        try:
            task["pm"].close()
        except Exception:
            pass

        if delete_file and task["type"] == "Download" and not task["pm"].is_complete():
            # Chỉ xóa đúng các tệp có trong meta (với thư mục: cả thư mục con đã rỗng).
            task["pm"].delete_data()
            progress_path = task["file_path"] + ".progress.json"
            try:
                if os.path.exists(progress_path):
                    os.remove(progress_path)
            except OSError:
                pass
        print(f"[P2PClient] Đã gỡ: {task['name']}")
        return True

    # ── Xem trước trước khi tải

    def query_peers(self, info_hash: str, trackers: Optional[List[Tracker]] = None) -> Optional[List[Dict]]:
        """
        Hỏi các tracker danh sách peer của một file, gộp kết quả.
        None nếu không liên lạc được tracker nào.
        """
        merged: Dict[str, Dict] = {}
        answered = False
        for host, port in trackers or self.trackers:
            try:
                with connect_tracker(host, port, timeout=4.0) as sock:
                    if not send_msg(sock, create_get_peers_msg(info_hash, self.peer_id)):
                        continue
                    resp = recv_msg(sock)
                if not isinstance(resp, dict) or resp.get("type") != MessageType.GET_PEERS_RESPONSE.value:
                    continue
                answered = True
                for peer in resp.get("peers") or []:
                    if isinstance(peer, dict) and peer.get("peer_id") not in merged:
                        merged[peer.get("peer_id")] = peer
            except Exception:
                continue
        return list(merged.values()) if answered else None

    def preview_meta(self, meta_file_path: str, download_dir: str) -> Dict:
        """Đọc file .meta.json và cho biết thông tin file, số peer đang có, tiến độ tải dở (nếu có)."""
        meta = load_metainfo(meta_file_path)
        validate_metainfo(meta)  # Từ chối meta có đường dẫn nguy hiểm ngay ở bước xem trước.
        info = meta["info"]
        info_hash = meta["info_hash"]

        peers = self.query_peers(info_hash, self._trackers_for(meta))
        target = os.path.join(download_dir, info["name"])

        resume_progress = None
        progress_file = target + ".progress.json"
        if os.path.exists(progress_file):
            try:
                with open(progress_file, "r") as f:
                    data = json.load(f)
                if data.get("info_hash") == info_hash:
                    if "bitfield_hex" in data:
                        bf = unpack_bitfield(bytes.fromhex(data["bitfield_hex"]), len(info["pieces"]))
                    else:  # File tiến độ của bản cũ: danh sách true/false
                        bf = data.get("bitfield") or []
                    if bf:
                        resume_progress = round(sum(1 for b in bf if b) * 100.0 / len(bf), 1)
            except Exception:
                pass

        with self._lock:
            existing = self._tasks.get(info_hash)

        return {
            "info_hash": info_hash,
            "name": info["name"],
            "file_size": info["file_size"],
            "piece_length": info["piece_length"],
            "num_pieces": len(info["pieces"]),
            "is_folder": "files" in info,
            "file_count": len(info["files"]) if "files" in info else 1,
            "tracker": ", ".join(format_tracker(t) for t in self._trackers_for(meta)),
            "tracker_ok": peers is not None,
            "peer_count": len(peers) if peers is not None else 0,
            "seeder_count": sum(1 for p in (peers or []) if p.get("left", 1) == 0),
            "target_path": target,
            "target_exists": os.path.exists(target),
            "resume_progress": resume_progress,
            "already_added": existing is not None,
        }

    # ── Xem trạng thái

    def get_status_list(self) -> List[Dict]:
        """Trả về danh sách trạng thái của tất cả file đang quản lý."""
        result = []
        with self._lock:
            for info_hash, task in self._tasks.items():
                pm: PieceManager = task["pm"]
                result.append({
                    "name": task["name"],
                    "type": task["type"],
                    "status": (f"{task['status']} [{task['engine'].current_path}"
                               + (", không mã hóa]" if task["engine"].path_encrypted is False else "]")
                               if task["type"] == "Download" and task.get("engine") is not None
                               and task["engine"].current_path
                               else task["status"]),
                    "progress": f"{pm.progress_percentage():.1f}%",
                    "pieces": f"{pm.completed_pieces_count()}/{pm.num_pieces}",
                    "info_hash": info_hash[:12] + "...",
                })
        return result

    def tracker_status(self) -> List[Dict]:
        """Trạng thái kênh signal tới từng tracker của máy này (cho giao diện)."""
        hub = self._signal_channel
        channels = hub.channels() if hub is not None else {}
        return [{"tracker": format_tracker(t),
                 "connected": bool(channels.get(t) and channels[t].is_connected)}
                for t in self.trackers]

    def set_upload_rate_limit(self, limit_bytes_per_sec: Optional[float]) -> None:
        """Cập nhật giới hạn tốc độ upload ngay lập tức mà không cần khởi động lại client.

        Args:
            limit_bytes_per_sec: Giới hạn mới tính theo byte/giây, hoặc ``None`` để bỏ giới hạn.

        Returns:
            None.

        Raises:
            ValueError: Nếu ``limit_bytes_per_sec`` không phải ``None`` và ``<= 0``.
        """
        if limit_bytes_per_sec is not None and limit_bytes_per_sec <= 0:
            raise ValueError("limit_bytes_per_sec phải lớn hơn 0 hoặc None")
        value = float(limit_bytes_per_sec) if limit_bytes_per_sec is not None else None
        self.upload_rate_limit = value
        self.node.upload_rate_limit = value

    def check_nat(self, timeout: float = 2.0) -> NATInfo:
        """Chạy kiểm tra NAT đầy đủ (RFC 3489) trên cổng tạm và cập nhật thông tin NAT an toàn.

        Dùng ``local_port=0`` để không đụng cổng UDP mà ``HolePunchManager`` đang giữ:
        - Không ghi đè ``self.nat_info`` đang tốt bằng kết quả lỗi tạm thời (``BLOCKED``/``UNKNOWN``).
        - Khi cùng ``public_ip`` và đo được loại NAT cụ thể, cập nhật ``nat_type`` tại chỗ để giữ
          nguyên ``public_port`` đang hoạt động và không kích hoạt reset mạng giả ở ``TransferEngine``.
        - Khi chưa có ``self.nat_info`` hoặc ``public_ip`` đã đổi, chỉ lưu kết quả hiển thị vào
          ``self._last_nat_check`` (không ghép IP mới với cổng cũ hay gán ``public_port=0`` cho engine).

        Args:
            timeout: Thời gian chờ mỗi yêu cầu STUN (giây).

        Returns:
            Đối tượng ``NATInfo`` phù hợp nhất để hiển thị lên giao diện.
        """
        detected = STUNClient(local_port=0, timeout=timeout).get_nat_info()
        transient = detected.nat_type in (NATType.BLOCKED, NATType.UNKNOWN)
        with self._lock:
            old = self.nat_info
            # Luôn lưu lại kết quả vừa đo (ẩn cổng tạm bằng 0) để hiển thị khi chưa có socket UDP.
            display = NATInfo(
                public_ip=detected.public_ip,
                public_port=0,
                local_ip=detected.local_ip,
                local_port=self.listen_port,
                nat_type=detected.nat_type,
            )
            if old is not None and not transient and (not detected.public_ip or detected.public_ip == old.public_ip):
                # Cập nhật tại chỗ để giữ nguyên public_port đang hoạt động và cùng tham chiếu nat_info.
                old.nat_type = detected.nat_type
                self._last_nat_check = NATInfo(
                    public_ip=old.public_ip,
                    public_port=old.public_port,
                    local_ip=old.local_ip,
                    local_port=old.local_port,
                    nat_type=detected.nat_type,
                )
                return self._last_nat_check
            if old is None or not transient:
                self._last_nat_check = display
            # Nếu old đang tốt mà STUN lần này lỗi/không rõ, giữ nguyên old và trả kết quả vừa đo cho UI.
            return display

    def verify_task_integrity(self, info_hash: str) -> Dict:
        """Kiểm tra toàn vẹn SHA-256 trên đĩa cho một file hoặc thư mục trong danh sách.

        Đọc mỗi mảnh đúng một lần theo chế độ chỉ đọc (không giữ ``self._lock`` khi I/O đĩa).
        Phân biệt rõ mảnh chưa tải (``missing_count``) với mảnh đã đánh dấu có nhưng bị hỏng trên đĩa
        (``corrupted_count``) để không báo nhầm "dữ liệu hỏng" với file đang tạm dừng tải dở.

        Args:
            info_hash: Mã định danh 64 ký tự hex của nhiệm vụ cần kiểm tra.

        Returns:
            Từ điển kết quả gồm ``info_hash``, ``name``, ``is_folder``, ``num_pieces``,
            ``verified_pieces``, ``missing_count``, ``corrupted_pieces``, ``corrupted_count``,
            ``intact`` và ``file_sha256`` (chỉ tính cho file đơn khi toàn vẹn 100%).

        Raises:
            KeyError: Nếu ``info_hash`` không có trong danh sách nhiệm vụ.
        """
        with self._lock:
            task = self._tasks.get(info_hash)
            if task is None:
                raise KeyError("Không tìm thấy file trong danh sách.")
            pm: PieceManager = task["pm"]
            name = task["name"]

        expected_have = pm.get_bitfield()
        verified = 0
        missing_count = 0
        corrupted: List[int] = []
        corrupted_count = 0
        whole_hash = hashlib.sha256() if not pm.is_multi_file else None
        all_bytes_read = True

        for idx in range(pm.num_pieces):
            data = pm._read_raw_piece(idx)
            if data is not None and pm._hash_matches(idx, data):
                verified += 1
                if whole_hash is not None:
                    whole_hash.update(data)
            elif not expected_have[idx]:
                # Mảnh chưa tải xong không phải dữ liệu hỏng.
                missing_count += 1
                all_bytes_read = False
            else:
                all_bytes_read = False
                corrupted_count += 1
                if len(corrupted) < 20:
                    corrupted.append(idx)

        intact = corrupted_count == 0 and missing_count == 0 and verified == pm.num_pieces
        file_sha256 = whole_hash.hexdigest() if (whole_hash is not None and intact and all_bytes_read) else None
        return {
            "info_hash": info_hash,
            "name": name,
            "is_folder": pm.is_multi_file,
            "num_pieces": pm.num_pieces,
            "verified_pieces": verified,
            "missing_count": missing_count,
            "corrupted_pieces": corrupted,
            "corrupted_count": corrupted_count,
            "intact": intact,
            "file_sha256": file_sha256,
        }

    def snapshot(self) -> Dict:
        """Ảnh chụp đầy đủ trạng thái client cho giao diện (chỉ đọc).

        Returns:
            Từ điển trạng thái gồm thông tin peer, tracker, tốc độ tổng, ``nat`` / ``nat_info``
            và danh sách ``tasks`` (kèm ``piece_states``).
        """
        with self._lock:
            tasks = [(h, dict(t)) for h, t in self._tasks.items()]
            nat_obj = self.nat_info
            last_check = self._last_nat_check

        items = []
        total_down = 0.0
        tracker_flags = []
        for info_hash, task in tasks:
            engine: Optional[TransferEngine] = task.get("engine")
            pm: PieceManager = task["pm"]
            if engine is not None:
                snap = engine.snapshot()
                tracker_flags.append(snap["tracker_ok"])
            else:
                snap = {"download_rate": 0.0, "peers": [], "eta_seconds": None,
                        "blocked": False, "downloaded_bytes": 0,
                        "path": None, "encrypted": None, "in_flight_pieces": []}
            downloading = task["state"] == STATE_DOWNLOADING
            down_rate = snap["download_rate"] if downloading else 0.0
            total_down += down_rate
            in_flight_set = set(snap.get("in_flight_pieces", [])) if downloading else set()
            items.append({
                "info_hash": info_hash,
                "name": task["name"],
                "type": task["type"],
                "state": task["state"],
                "status": task["status"],
                "error": task.get("error"),
                "file_path": task.get("file_path"),
                "meta_path": task.get("meta_path"),
                "file_size": pm.file_size,
                "is_folder": pm.is_multi_file,
                "file_count": pm.file_count,
                "num_pieces": pm.num_pieces,
                "have_pieces": pm.completed_pieces_count(),
                "piece_states": _encode_piece_map(pm.get_bitfield(), in_flight_set),
                "progress": round(pm.progress_percentage(), 1),
                "downloaded_bytes": snap.get("downloaded_bytes", 0),
                "download_rate": down_rate,
                "upload_rate": self.node.file_upload_rate(info_hash),
                "uploaded_bytes": self.node.file_uploaded_bytes(info_hash),
                "eta_seconds": snap.get("eta_seconds") if downloading else None,
                "download_peers": snap.get("peers", []) if downloading else [],
                "upload_peers": self.node.snapshot_uploads(info_hash),
                "blocked": snap.get("blocked", False),
                "path": snap.get("path") if downloading else None,
                # Theo mảnh vừa nhận thật trên đường hiện tại; None khi chưa nhận mảnh nào.
                "encrypted": snap.get("encrypted") if downloading else None,
            })

        # Tracker được coi là "ok" nếu lần liên lạc gần nhất của bất kỳ engine nào thành công.
        tracker_ok = None
        if any(flag is True for flag in tracker_flags):
            tracker_ok = True
        elif any(flag is False for flag in tracker_flags):
            tracker_ok = False

        # Ưu tiên hiển thị kết quả đo NAT mới hơn nếu đã đổi IP hoặc lúc đầu chưa có STUN.
        display_nat = nat_obj
        if last_check is not None and (
            nat_obj is None
            or (last_check.public_ip and last_check.public_ip != nat_obj.public_ip)
        ):
            display_nat = last_check

        nat_text = None
        if display_nat:
            endpoint = (f"{display_nat.public_ip}:{display_nat.public_port}"
                        if display_nat.public_port else (display_nat.public_ip or "không rõ IP"))
            nat_text = f"{endpoint} ({display_nat.nat_type})"

        return {
            "peer_id": self.peer_id,
            "ip": self.my_ip,
            "port": self.listen_port,
            "tracker": f"{self.tracker_host}:{self.tracker_port}",
            "trackers": self.tracker_status(),
            "tracker_ok": tracker_ok,
            "download_rate": total_down,
            "upload_rate": self.node.upload_meter.rate(),
            "nat": nat_text,
            "nat_info": _format_nat_detail(display_nat),
            "tasks": items,
        }
