import os
import json
import random
import select
import time
import socket
import base64
import binascii
import ipaddress
import threading
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from typing import Dict, List, Optional, Tuple, Any
from storage.piece_manager import PieceManager
from protocol.messages import (
    MessageType,
    enable_tcp_nodelay,
    send_msg,
    recv_msg,
    create_announce_msg,
    create_get_peers_msg,
    create_handshake_msg,
    create_request_msg,
    pack_bitfield
)
from .selection import choose_next_piece, rank_pieces
from .connection import PeerConnection
from .peer_selector import PeerSelector
from .stats import RateMeter
from .pex import PexManager, valid_peer_address
from .tracker_pool import Tracker, TrackerPool, format_tracker
from nat.stun_client import STUNClient, NATInfo, NATType
from nat.relay import RelayFullError, open_relay
from protocol.auth import connect_tracker
from protocol.secure import SecureChannel, new_keypair

FAILED_PEER_COOLDOWN = 120.0
MAX_BAD_DATA_STRIKES = 4

class TransferEngine:
    """
    Động cơ chuyển tải file P2P: Quản lý việc kết nối đến Tracker, kết nối trực tiếp đến các Peer khác,
    và điều phối các Worker Thread để tải song song các mảnh (Pieces) còn thiếu.
    """
    HEARTBEAT_INTERVAL = 20.0
    PUNCH_RETRY_INTERVAL = 6.0
    PUNCH_SLOW_INTERVAL = 60.0  # Khoảng cách đục lỗ lại tới một peer sau 3 lần hỏng liên tiếp
    UDP_SILENCE_LIMIT = 5.0  # UDP im lặng lâu hơn mức này thì relay tới peer đó chạy lại
    DIRECT_TCP_PROBE_TIMEOUT = 2.0
    HAVE_WAIT = 5.0  # Peer đang tải dở mà chưa có mảnh mình cần: chờ nó báo HAVE tối đa ngần này
    TCP_PIPELINE_DEPTH = 4
    PEX_CONNECT_TIMEOUT = 2.0   # Giây; kết nối riêng để hỏi PEX nên ngắn, không chặn ANNOUNCE lâu
    _PRIVATE_LAN_NETWORKS = (
        ipaddress.IPv4Network("10.0.0.0/8"),
        ipaddress.IPv4Network("172.16.0.0/12"),
        ipaddress.IPv4Network("192.168.0.0/16"),
        ipaddress.IPv4Network("169.254.0.0/16"),
    )

    def __init__(self, peer_id: str, tracker_host: str, tracker_port: int,
                 listen_port: int, piece_manager: PieceManager,
                 max_workers: int = 4, my_ip: str = "",
                 nat_info: Optional[NATInfo] = None,
                 signal_channel: Optional[Any] = None,
                 transport: str = "tcp", udp_transfer: Optional[Any] = None,
                 udp_parallel: int = 4, strategy: str = "rarest_first",
                 trackers: Optional[List[Tracker]] = None,
                 pex: Optional[PexManager] = None, encrypt: bool = True):
        if not isinstance(udp_parallel, int) or not 1 <= udp_parallel <= 4:
            raise ValueError("udp_parallel phải trong khoảng 1–4")
        self.peer_id = peer_id
        self.tracker_host = tracker_host
        self.tracker_port = tracker_port
        self.listen_port = listen_port
        self.piece_manager = piece_manager
        self.max_workers = max_workers
        self.my_ip = my_ip          # IP LAN của máy — báo cho Tracker để peer khác kết nối đúng chỗ
        self.info_hash = piece_manager.metainfo["info_hash"]
        # Danh sách tracker theo thứ tự ưu tiên và trạng thái sống/chết của từng cái.
        # Mặc định chỉ có tracker_host:tracker_port như trước.
        self.tracker_pool = TrackerPool(list(trackers) if trackers else [(tracker_host, tracker_port)])
        # Danh sách peer học được qua PEX; dùng chung với PeerNode nếu có (xem _adopt_node_pex).
        self.pex = pex or PexManager(peer_id)
        self._pex_shared = pex is not None

        # Thông tin NAT từ STUN (None = chưa chạy STUN hoặc STUN thất bại)
        self.nat_info: Optional[NATInfo] = nat_info
        # Kênh signaling với Tracker để yêu cầu đục lỗ NAT khi kết nối trực tiếp thất bại
        self.signal_channel = signal_channel
        self.transport = transport
        self.udp_transfer = udp_transfer
        self.udp_parallel = udp_parallel
        self.strategy = strategy
        self.encrypt = encrypt

        self.is_running = False
        self.lock = threading.Lock()
        self._announce_stop = threading.Event()
        self._announce_thread: Optional[threading.Thread] = None
        self._last_tracker_error: Optional[str] = None
        self._next_punch_attempt: Dict[str, float] = {}
        self.current_path: Optional[str] = None
        # Trạng thái của chế độ auto
        self._auto_socks: set[socket.socket] = set()  # Kết nối DIRECT_TCP/RELAY đang mở
        self._udp_peers: set[str] = set()  # Peer mà phiên UDP đang chạy đã tải được mảnh
        self._punch_attempts: Dict[str, int] = {}
        self._punch_busy_until = 0.0
        self._relay_full = False
        self._ranked_pieces: List[int] = []  # Mảnh còn thiếu theo thứ tự nên tải, xếp lại mỗi giây
        self._rank_again_at = 0.0
        # Mảnh gần nhất trên current_path có được mã hóa không; None khi chưa nhận mảnh nào.
        # Giao diện dựa vào cờ này để hiện nhãn "đã mã hóa", không dựa vào tên đường.
        self.path_encrypted: Optional[bool] = None
        self._worker_threads: List[threading.Thread] = []

        # Quản lý danh sách các peer đã kết nối
        self.connected_peers: Dict[str, Dict] = {}
        self._selectors = {path: PeerSelector() for path in
                           ("DIRECT_TCP", "DIRECT_UDP", "RELAY")}
        self.peer_selector = self._selectors["DIRECT_TCP"]
        self.failed_peers: Dict[str, float] = {}
        self.pending_bad_reports: set[str] = set()
        self._worker_connections: set[PeerConnection] = set()

        # Đánh dấu các piece đang được tải (tránh 2 luồng tải trùng piece)
        self.in_flight_pieces: set = set()

        # Đường dẫn file lưu vết tiến độ resume
        self.progress_file = f"{piece_manager.target_file_path}.progress.json"

        # Số liệu cho giao diện: tốc độ tải tổng và theo từng peer.
        self.download_meter = RateMeter()
        self.peer_meters: Dict[str, RateMeter] = {}
        # Tracker trả về BLOCKED nếu admin đã chặn peer này.
        self.blocked_by_tracker = False
        # Lần cuối liên lạc Tracker thành công (None = chưa từng / đang lỗi).
        self.tracker_ok: Optional[bool] = None

    def _adopt_node_pex(self, peer_node) -> None:
        """Dùng chung danh sách PEX với PeerNode để PeerNode trả lời PEX bằng những gì engine biết."""
        if peer_node is not None and not self._pex_shared and hasattr(peer_node, "pex_for"):
            shared = peer_node.pex_for(self.info_hash)
            shared.add_from_tracker(self.pex.known_peers())
            self.pex = shared
            self._pex_shared = True

    def start_download(self, peer_node=None) -> bool:
        """Bắt đầu quá trình tải tập tin song song."""
        self.peer_node = peer_node
        self._adopt_node_pex(peer_node)
        self._load_progress() # Dùng load_progress tránh việc verify lại toàn bộ hash -> Lâu lắc
        verified_before = sum(self.piece_manager._get_piece_bounds(i)[1]
                              for i in range(self.piece_manager.num_pieces)
                              if self.piece_manager.has_piece(i))
        time_start = time.monotonic()

        print(f"[TransferEngine {self.peer_id}] Khởi động tải tập tin: {self.piece_manager.info['name']}")

        self.start_announcing()


        # Tạo và chạy luồng Worker Pool tải song song
        worker_threads = []
        worker_count = 1 if self.transport in ("auto", "udp") else self.max_workers
        for i in range(worker_count):
            target = (self._auto_worker_loop if self.transport == "auto" else
                      self._udp_worker_loop if self.transport == "udp" else self._worker_loop)
            args = (i,) if self.transport == "tcp" else ()
            t = threading.Thread(target=target, args=args, daemon=True)
            t.start()
            worker_threads.append(t)
        self._worker_threads = worker_threads


        # Chờ cho tới khi tải xong 100% hoặc bị dừng
        # Lưu progress mỗi 10 giây thay vì mỗi 0.5s — tránh ghi JSON lớn liên tục
        last_save = 0
        while self.is_running and not self.piece_manager.is_complete():
            time.sleep(0.5)
            now = time.time()
            if now - last_save >= 10.0:
                self._save_progress()
                last_save = now

        if self.piece_manager.is_complete():
            print(f"[TransferEngine {self.peer_id}] TẢI HOÀN TẤT 100%! Bắt đầu chuyển sang chế độ Seeder.")
            elapsed = time.monotonic() - time_start
            new_bytes = self.piece_manager.file_size - verified_before
            total_MiB = self.piece_manager.file_size / 1_048_576
            speed_MiBs = new_bytes / 1_048_576 / elapsed if elapsed > 0 else 0
            speed_Mbps = new_bytes * 8 / 1_000_000 / elapsed if elapsed > 0 else 0
            print(f"[TransferEngine {self.peer_id}] TẢI HOÀN TẤT 100%!")
            print(f"  Thời gian : {elapsed:.2f} giây")
            print(f"  Kích thước: {total_MiB:.2f} MiB")
            print(f"  Đã tải lượt này: {new_bytes / 1_048_576:.2f} MiB")
            print(f"  Tốc độ TB : {speed_MiBs:.2f} MiB/s  ({speed_Mbps:.1f} Mbps)")
            self._announce_to_tracker(event="completed")
            self._remove_progress_file()
            return True
        
        return False

    def start_announcing(self, peer_node=None) -> None:
        """Đăng ký file và duy trì heartbeat, kể cả khi đang seeding."""
        if peer_node is not None:
            self.peer_node = peer_node
            self._adopt_node_pex(peer_node)
        if self.is_running:
            return
        if self._announce_stop.is_set():
            return
        try:
            self._announce_to_tracker(event="started", raise_on_error=True)
            alive = [format_tracker(t) for t in self.tracker_pool.trackers
                     if self.tracker_pool.is_alive(t)]
            print(f"[TransferEngine {self.peer_id}] Đã đăng ký với tracker {', '.join(alive)}")
        except ConnectionError as exc:
            # Mọi tracker đều lỗi. Đang tải dở mà còn biết peer qua PEX thì vẫn chạy tiếp,
            # và tiếp tục thử ANNOUNCE định kỳ; không biết ai thì báo lỗi như trước.
            if (self.blocked_by_tracker or self.piece_manager.is_complete()
                    or not self.pex.known_peers()):
                raise
            print(f"[TransferEngine {self.peer_id}] Không tracker nào trả lời ({exc}); "
                  f"tải tiếp bằng {len(self.pex.known_peers())} peer đã biết qua PEX")
        self.is_running = True
        self._announce_thread = threading.Thread(
            target=self._periodic_announce, daemon=True
        )
        self._announce_thread.start()

    def _tracker_request(self, message: Dict, response_type: MessageType,
                         tracker: Optional[Tracker] = None) -> Dict:
        host, port = tracker or (self.tracker_host, self.tracker_port)
        with connect_tracker(host, port, timeout=5.0) as sock:
            if not send_msg(sock, message):
                raise ConnectionError("Không gửi được yêu cầu")
            response = recv_msg(sock)
        if not isinstance(response, dict) or response.get("type") != response_type.value:
            raise ConnectionError(f"Phản hồi tracker không hợp lệ: {response!r}")
        return response

    def _announce_one(self, tracker: Tracker, msg: Dict, want_peers: bool) -> List[Dict]:
        """ANNOUNCE (và GET_PEERS nếu cần) tới một tracker; ném lỗi nếu tracker không nhận."""
        resp = self._tracker_request(msg, MessageType.ANNOUNCE_RESPONSE, tracker)
        status = resp.get("status")
        if status == "BLOCKED":
            raise PermissionError("Tracker đã chặn peer này")
        if status != "OK":
            raise ConnectionError(f"Tracker từ chối ANNOUNCE: {resp!r}")
        if not want_peers:
            return []
        p_resp = self._tracker_request(create_get_peers_msg(self.info_hash, self.peer_id),
                                       MessageType.GET_PEERS_RESPONSE, tracker)
        peers = p_resp.get("peers")
        return [p for p in peers if isinstance(p, dict)] if isinstance(peers, list) else []

    def _announce_to_tracker(self, event: str = "started", raise_on_error: bool = False) -> List[Dict]:
        """
        Gửi ANNOUNCE tới mọi tracker (song song) và gộp danh sách peer chúng trả về.

        Chỉ cần một tracker trả lời là lượt ANNOUNCE thành công; peer nào do tracker nào
        trả về được ghi lại để đục lỗ / relay qua đúng tracker đó.
        """
        bad_to_report: List[str] = []
        try:
            downloaded_bytes = int((self.piece_manager.progress_percentage() / 100.0) * self.piece_manager.file_size)
            left_bytes = self.piece_manager.file_size - downloaded_bytes

            # Đính kèm UDP endpoint từ STUN nếu có
            udp_port  = self.nat_info.public_port if self.nat_info else 0
            public_ip = self.nat_info.public_ip   if self.nat_info else ""
            with self.lock:
                bad_to_report = list(self.pending_bad_reports)
                self.pending_bad_reports.clear()

            msg = create_announce_msg(
                info_hash=self.info_hash,
                peer_id=self.peer_id,
                port=self.listen_port,
                ip=self.my_ip,          # IP LAN — Tracker dùng làm fallback
                event=event,
                downloaded=downloaded_bytes,
                left=left_bytes,
                udp_port=udp_port,
                public_ip=public_ip,
                bad_peers=bad_to_report,
                name=self.piece_manager.info.get("name", ""),
            )
            want_peers = not (event == "stopped" or self.piece_manager.is_complete())
            blocked: List[Tracker] = []

            def one(tracker: Tracker) -> List[Dict]:
                try:
                    return self._announce_one(tracker, msg, want_peers)
                except PermissionError:
                    blocked.append(tracker)
                    raise

            try:
                results = self.tracker_pool.request_all(one)
            except Exception:
                if blocked and len(blocked) == len(self.tracker_pool.trackers):
                    if not self.blocked_by_tracker:
                        print(f"[TransferEngine {self.peer_id}] Lỗi: Tracker đã chặn peer này.")
                    self.blocked_by_tracker = True
                    raise ConnectionError("Tracker đã chặn peer này")
                raise
            bad_to_report = []
            self.blocked_by_tracker = False
            self.tracker_ok = True

            with self.lock:
                self._last_tracker_error = None

            merged: Dict[str, Dict] = {}
            for tracker, peers in results.items():
                self.tracker_pool.remember_peers(tracker, peers)
                for peer in peers:
                    peer_id = peer.get("peer_id")
                    if isinstance(peer_id, str) and peer_id not in merged:
                        merged[peer_id] = peer
            peers = list(merged.values())
            if peers:
                self.pex.add_from_tracker(peers)
            return peers
        except Exception as exc:
            if not self.blocked_by_tracker:
                self.tracker_ok = False
            if bad_to_report:
                with self.lock:
                    self.pending_bad_reports.update(bad_to_report)
            if len(self.tracker_pool.trackers) == 1:
                error = f"Tracker {self.tracker_host}:{self.tracker_port}: {exc}"
            else:
                error = f"Mọi tracker đều lỗi: {exc}"
            if raise_on_error:
                raise ConnectionError(error) from exc
            with self.lock:
                should_log = error != self._last_tracker_error
                self._last_tracker_error = error
            if should_log:
                print(f"[TransferEngine {self.peer_id}] Lỗi ANNOUNCE: {error}")
            return []

    def _discover_peers(self, event: str = "started") -> List[Dict]:
        """
        Danh sách peer để thử kết nối: những peer tracker vừa trả về, cộng thêm peer
        học được qua PEX mà tracker không nhắc tới (kể cả khi mọi tracker đều sập).
        """
        peers = self._announce_to_tracker(event=event)
        if self.piece_manager.is_complete():
            return peers
        seen = {p.get("peer_id") for p in peers}
        extras = [p for p in self.pex.known_peers()
                  if p.get("peer_id") not in seen and p.get("peer_id") != self.peer_id]
        return peers + extras

    def _pex_round(self, peers: List[Dict], max_exchanges: int = 5) -> None:
        """
        Hỏi PEX một số peer kết nối TCP trực tiếp được (mỗi peer tối đa một lần mỗi phút).

        Kết nối mở riêng cho PEX rồi đóng ngay, không chen vào luồng tải mảnh. Peer học
        qua PEX được xác minh ở bước này: bắt tay thành công mới được chuyển tiếp cho người khác.
        """
        # Đang tải qua relay/UDP mà tracker vẫn sống thì TCP trực tiếp gần như chắc chắn
        # không tới được; bỏ lượt này để không làm chậm nhịp ANNOUNCE.
        if (self.transport != "tcp" and self.current_path not in (None, "DIRECT_TCP")
                and self.tracker_ok):
            return
        done = 0
        for peer in peers:
            if done >= max_exchanges or not self.is_running:
                return
            peer_id, ip, port = peer.get("peer_id"), peer.get("ip"), peer.get("port")
            if (not isinstance(peer_id, str) or peer_id == self.peer_id
                    or not valid_peer_address(ip, port)
                    or not self._should_try_direct_tcp(peer)
                    or not self.pex.due_for_exchange(peer_id)):
                continue
            connection = self._create_connection(peer_id, ip, port, timeout=self.PEX_CONNECT_TIMEOUT)
            if connection is None:
                continue
            try:
                self._exchange_pex(connection)
                done += 1
            finally:
                connection.close()

    def _exchange_pex(self, connection: PeerConnection) -> None:
        """Hỏi–đáp PEX trên một kết nối đã bắt tay và gộp kết quả vào danh sách."""
        answer = connection.exchange_pex(
            self.pex.peers_to_share(exclude=connection.remote_peer_id), self.listen_port)
        if answer is None:
            return
        added = self.pex.add_from_pex(answer)
        if added:
            print(f"[TransferEngine {self.peer_id}] PEX: biết thêm {added} peer "
                  f"từ {connection.remote_peer_id}")

    def _request_punch(self, peer_id: str) -> bool:
        """Yêu cầu đục lỗ qua tracker đã trả về peer đích (nếu kênh signal hỗ trợ nhiều tracker)."""
        if hasattr(self.signal_channel, "ensure"):
            return self.signal_channel.request_punch(
                peer_id, prefer=self.tracker_pool.trackers_for(peer_id))
        return self.signal_channel.request_punch(peer_id)

    def _open_relay(self, peer_id: str):
        """Mở relay tới ``peer_id`` qua lần lượt các tracker đã trả về peer đó."""
        last_error: Optional[Exception] = None
        for host, port in self.tracker_pool.trackers_for(peer_id):
            if not self.is_running:
                break
            try:
                return open_relay(host, port, self.peer_id, peer_id, self.info_hash,
                                  on_socket=self._track_socket)
            except (OSError, ConnectionError) as exc:
                if not isinstance(last_error, RelayFullError):  # Nơi gọi chờ thêm khi relay hết chỗ
                    last_error = exc
        raise last_error or ConnectionError("Không có tracker nào để mở relay")

    def _periodic_announce(self) -> None:
        """Gửi ANNOUNCE cập nhật định kỳ 20 giây một lần."""
        while not self._announce_stop.wait(self.HEARTBEAT_INTERVAL):
            event = "completed" if self.piece_manager.is_complete() else "started"
            peers = self._discover_peers(event=event)
            if not peers or self.piece_manager.is_complete():
                continue
            if self.transport == "tcp":
                self._update_peer_connections(peers)
            self._pex_round(peers)

    def _update_peer_connections(self, peers_list: List[Dict]) -> None:
        """Lấy bitfield của Peer mới và lưu thông tin kết nối vào bộ nhớ."""
        for p_info in peers_list:
            p_id = p_info.get("peer_id")
            ip   = p_info.get("ip")
            port = p_info.get("port")

            if not p_id or not ip or not port:
                continue

            # Kiểm tra nhanh trong lock (không làm network ở đây)
            with self.lock:
                if p_id == self.peer_id or p_id in self.connected_peers:
                    continue
                # Peer vừa bị ngắt do chết/gửi sai dữ liệu → bỏ qua trong thời gian cooldown
                failed_at = self.failed_peers.get(p_id)
                if failed_at is not None:
                    if time.time() - failed_at < FAILED_PEER_COOLDOWN:
                        continue
                    del self.failed_peers[p_id]

            # Connection probe chỉ dùng lấy bitfield, worker sẽ tạo connection dài hạn riêng.
            connection = self._create_connection(p_id, ip, port)
            if connection is None:
                continue

            bitfield = list(connection.bitfield or [])
            # Tận dụng kết nối thăm dò để hỏi PEX (mỗi peer tối đa một lần mỗi phút).
            if self.pex.due_for_exchange(p_id):
                self._exchange_pex(connection)
            connection.close()

            with self.lock:
                if p_id not in self.connected_peers:
                    # Không lưu socket dùng chung; mỗi worker tự quản lý socket của mình.
                    self.connected_peers[p_id] = {
                        "bitfield":       bitfield,
                        "ip":             ip,
                        "port":           port,
                        "bad_data_count": 0,
                    }
                    have_count = sum(1 for b in bitfield if b)
                    print(f"[TransferEngine {self.peer_id}] Biết Peer {p_id} ({ip}:{port}) "
                          f"| {have_count}/{len(bitfield)} mảnh")

    def _udp_worker_loop(self) -> None:
        """Một seeder mỗi lượt tải; không dùng TCP để lấy mảnh."""
        if not self.udp_transfer or not self.signal_channel:
            print(f"[TransferEngine {self.peer_id}] UDP cần STUN và signal channel với tracker")
            self.is_running = False
            return
        deadline = time.monotonic() + 100.0
        attempts = {}
        seeder_ids: List[str] = []
        while self.is_running and not self.piece_manager.is_complete() and not seeder_ids:
            peers = self._discover_peers()
            for peer in peers:
                peer_id = peer.get("peer_id")
                if not peer_id or peer_id == self.peer_id or peer.get("left") != 0:
                    continue
                if self.udp_transfer.manager.get_endpoint(peer_id):
                    seeder_ids.append(peer_id)
                    continue
                now = time.monotonic()
                if (peer.get("udp_port") and attempts.get(peer_id, 0) < 3
                        and now >= self._next_punch_attempt.get(peer_id, 0.0)):
                    self._next_punch_attempt[peer_id] = now + self.PUNCH_RETRY_INTERVAL
                    attempts[peer_id] = attempts.get(peer_id, 0) + 1
                    print(f"[TransferEngine {self.peer_id}] Kiểm tra ứng viên UDP "
                          f"{peer_id}, lượt {attempts[peer_id]}/3")
                    self._request_punch(peer_id)
            if not seeder_ids:
                if time.monotonic() >= deadline:
                    print(f"[TransferEngine {self.peer_id}] Không tạo được đường UDP trực tiếp "
                          "sau 100 giây; cặp mạng này cần mở cổng hoặc relay")
                    self.is_running = False
                    return
                time.sleep(2.0)

        print(f"[TransferEngine {self.peer_id}] Tải UDP trực tiếp từ {seeder_ids}")
        if not self._download_udp_session(seeder_ids) and self.is_running:
            self.is_running = False

    @staticmethod
    def _extract_piece_bytes(resp: Dict[str, Any]) -> Optional[bytes]:
        """
        Trích xuất dữ liệu byte thô từ phản hồi PIECE (hỗ trợ cả nhị phân và Base64 cũ).

        Args:
            resp: Thông điệp PIECE nhận được từ peer.

        Returns:
            Dữ liệu ``bytes`` hợp lệ, hoặc ``None`` nếu kiểu dữ liệu hoặc Base64 không hợp lệ.
        """
        data = resp.get("data")
        if isinstance(data, (bytes, bytearray)):
            return bytes(data)
        if isinstance(data, str):
            try:
                return base64.b64decode(data, validate=True)
            except (ValueError, binascii.Error):
                return None
        return None

    def _should_try_direct_tcp(self, peer: Dict) -> bool:
        """
        Kiểm tra có nên thử kết nối TCP trực tiếp tới ``peer`` hay không.

        Chỉ bỏ qua khi IP peer là địa chỉ LAN riêng (RFC 1918 / link-local) và
        cả hai peer đều có public IP từ STUN nhưng khác nhau. Loopback, cùng LAN,
        IP public và trường hợp thiếu public IP vẫn trả ``True``.

        Args:
            peer: Thông tin peer từ tracker (chứa ``ip`` và tùy chọn ``public_ip``).

        Returns:
            ``True`` nếu nên thử kết nối TCP trực tiếp, ``False`` nếu cần bỏ qua.
        """
        ip = peer.get("ip", "")
        if not isinstance(ip, str):
            return False
        try:
            addr = ipaddress.IPv4Address(ip)
        except ValueError:
            return False

        # Dùng dải LAN/link-local để tránh nhận nhầm dải tài liệu RFC 5737 (vd 203.0.113.9) là LAN.
        is_private_lan = (
            not addr.is_loopback
            and any(addr in network for network in self._PRIVATE_LAN_NETWORKS)
        )
        my_public_ip = self.nat_info.public_ip if self.nat_info else ""
        peer_public_ip = peer.get("public_ip", "")
        if (
            is_private_lan
            and isinstance(peer_public_ip, str)
            and my_public_ip
            and peer_public_ip
            and my_public_ip != peer_public_ip
        ):
            return False
        return True

    def _connect_and_handshake(self, ip: str, port: int, timeout: float = 5.0) -> Optional[socket.socket]:
        """
        Mở socket TCP tới peer, bật TCP_NODELAY và thực hiện bắt tay HANDSHAKE.

        Args:
            ip: Địa chỉ IP của peer đích.
            port: Cổng TCP lắng nghe của peer đích.
            timeout: Thời gian chờ kết nối và bắt tay theo giây.

        Returns:
            Socket đã handshake thành công, hoặc ``None`` nếu thất bại.
        """
        sock = None
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(timeout)
            sock.connect((ip, port))
            enable_tcp_nodelay(sock)
            secure = self._handshake_existing_socket(sock, plain=not self.encrypt)
            if secure is None:
                sock.close()
            return secure
        except Exception:
            if sock is not None:
                sock.close()
            return None

    def _handshake_existing_socket(self, sock: socket.socket,
                                   plain: bool = False) -> Optional[socket.socket]:
        """HANDSHAKE + trao đổi khóa trên socket direct hoặc relay.

        Trả về kênh đã mã hóa, hoặc None nếu bắt tay thất bại hay máy kia không gửi pubkey.
        Có ``plain`` (nối thẳng, máy này tắt mã hóa) mà máy kia cũng tắt thì trả về chính socket.
        """
        private_key, my_pubkey = new_keypair()
        if not send_msg(sock, create_handshake_msg(self.info_hash, self.peer_id, my_pubkey, plain=plain)):
            return None
        response = recv_msg(sock)
        if not (isinstance(response, dict)
                and response.get("type") == MessageType.HANDSHAKE_RESPONSE.value
                and response.get("info_hash") == self.info_hash):
            return None
        if plain and response.get("plain") is True:
            return sock
        try:
            return SecureChannel(sock, private_key, response.get("pubkey"),
                                 self.info_hash, is_initiator=True)
        except ValueError as exc:
            print(f"[TransferEngine {self.peer_id}] Không lập được kênh mã hóa: {exc}")
            return None

    def _set_path(self, path: str) -> None:
        """Đổi đường truyền đang thử; đường mới chưa được coi là đã mã hóa cho tới mảnh đầu tiên."""
        if path != self.current_path:
            self.path_encrypted = None
        self.current_path = path

    def _mark_encrypted(self, sock) -> None:
        """Ghi nhận mảnh vừa nhận trên đường hiện tại có qua kênh mã hóa (SecureChannel) hay không."""
        self.path_encrypted = getattr(type(sock), "IS_SECURE_CHANNEL", False)

    def _claim_piece(self, bitfield: List[bool], held: set) -> Optional[int]:
        """
        Nhận quyền tải một mảnh còn thiếu mà peer có, để các phiên không tải trùng nhau.

        Khi mọi mảnh đều đã có phiên khác nhận, phiên đang rảnh (``held`` rỗng) tải trùng một
        mảnh dở dang để peer chậm không kéo dài đoạn cuối.

        Args:
            bitfield: Các mảnh peer đang có, dài đúng bằng số mảnh của file.
            held: Các mảnh phiên này đã nhận mà chưa xong.

        Returns:
            Chỉ số mảnh, hoặc ``None`` nếu lúc này không có gì để nhận.
        """
        with self.lock:
            now = time.monotonic()
            if now >= self._rank_again_at:
                self._ranked_pieces = rank_pieces(
                    self.piece_manager.missing_pieces(),
                    [info["bitfield"] for info in self.connected_peers.values()], self.strategy)
                self._rank_again_at = now + 1.0
            owned = self.piece_manager.bitfield
            piece_index = next((i for i in self._ranked_pieces if bitfield[i] and not owned[i]
                                and i not in self.in_flight_pieces), None)
            if piece_index is None and not held:
                missing = [i for i in self._ranked_pieces if not owned[i]]
                if self.in_flight_pieces.issuperset(missing):  # Mảnh nào cũng có phiên nhận: đoạn cuối thật
                    piece_index = random.choice([i for i in missing if bitfield[i]] or [None])
            if piece_index is not None:
                self.in_flight_pieces.add(piece_index)
            return piece_index

    def _release_pieces(self, piece_indexes) -> None:
        with self.lock:
            self.in_flight_pieces.difference_update(piece_indexes)

    def _track_socket(self, sock: socket.socket) -> None:
        """Ghi nhớ kết nối để ``stop()`` đóng được ngay; engine đã dừng rồi thì đóng luôn."""
        with self.lock:
            self._auto_socks = {s for s in self._auto_socks if s.fileno() != -1} | {sock}
        if not self.is_running:
            self._close_auto_sockets()

    def _close_auto_sockets(self) -> None:
        """Đóng mọi kết nối của chế độ auto để các luồng đang chờ dữ liệu thoát ngay."""
        with self.lock:
            socks = list(self._auto_socks)
        for sock in socks:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()

    def _download_tcp_session(self, sock: socket.socket, peer_id: str, path: str) -> bool:
        """
        Tải các mảnh còn thiếu qua socket direct hoặc relay bằng pipeline FIFO.

        Duy trì tối đa ``TCP_PIPELINE_DEPTH`` yêu cầu đang bay, xử lý CHOKE theo
        đúng thứ tự FIFO và luôn giải phóng mọi slot đã reserve trong ``finally``.
        Kết thúc khi peer không còn mảnh nào cần tải, hoặc khi UDP đã thay được relay.
        Hỗ trợ đồng thời dữ liệu PIECE nhị phân mới và JSON Base64 cũ.

        Args:
            sock: Socket direct hoặc relay đã hoàn tất HANDSHAKE.
            peer_id: Định danh của peer gửi.
            path: Tên tuyến tải (ví dụ ``DIRECT_TCP`` hoặc ``RELAY``).

        Returns:
            True nếu file đã hoàn tất, False nếu phiên tải lỗi hoặc bị dừng.
        """
        self._track_socket(sock)
        connection = PeerConnection(self.peer_id, peer_id, self.info_hash, "", 0)
        selector = self._selectors[path]
        pending: deque[Tuple[int, float]] = deque()
        session_failed = False
        try:
            connection.attach_handshaken_socket(sock)
            if not self._has_expected_piece_count(connection):
                return False
            # Socket relay nối tới tracker nên IP của nó không phải IP của peer.
            ip, port = sock.getpeername()[:2] if path == "DIRECT_TCP" else (None, None)
            with self.lock:
                self.connected_peers[peer_id] = {
                    "bitfield": connection.bitfield, "ip": ip, "port": port,
                    "bad_data_count": 0, "path": path,
                }
                self._rank_again_at = 0.0  # Thêm một peer thì độ hiếm đổi: xếp lại ngay
            connection.send_interested()
            connection.set_timeout(15.0)
            print(f"[TransferEngine {self.peer_id}] Đường {path} tới {peer_id} sẵn sàng")

            target_depth = self.TCP_PIPELINE_DEPTH
            choke_deadline = time.monotonic() + 20.0
            have_deadline = time.monotonic() + self.HAVE_WAIT

            while self.is_running:
                while self.is_running and len(pending) < target_depth:
                    # UDP đang tải tốt từ chính peer này thì relay thôi xin thêm, chỉ nhận nốt phần đã xin.
                    yielding = path == "RELAY" and self._udp_delivers(peer_id)
                    next_piece = None if yielding else self._claim_piece(
                        connection.bitfield, {index for index, _ in pending})
                    if next_piece is None:
                        if pending:
                            break
                        if (path != "DIRECT_TCP" or all(connection.bitfield)
                                or self.piece_manager.is_complete() or time.monotonic() >= have_deadline):
                            return self.piece_manager.is_complete()
                        # Peer nối thẳng còn đang tải dở: giữ kết nối, chờ nó báo có mảnh mới.
                        if select.select([sock], [], [], 0.5)[0] and not connection.receive():
                            return False
                        continue
                    chosen = selector.select_peer([(peer_id, {})], self._piece_size(next_piece))
                    if chosen is None:
                        self._release_pieces([next_piece])
                        break
                    # Đưa vào pending ngay sau khi reserve để finally giải phóng nếu gửi lỗi.
                    pending.append((next_piece, time.perf_counter()))
                    if not connection.send_request(next_piece):
                        session_failed = True
                        return False

                if not self.is_running:
                    return False

                if not pending:
                    # Không có request đang bay và selector đang cooldown (CHOKE/backoff).
                    if time.monotonic() >= choke_deadline:
                        return False
                    time.sleep(0.1)
                    continue

                response = connection.receive_piece_or_control()
                if not response:
                    session_failed = True
                    return False

                resp_type = response.get("type")
                expected_piece_idx, started = pending[0]
                if resp_type == MessageType.CHOKE.value:
                    pending.popleft()
                    self._release_pieces([expected_piece_idx])
                    selector.record_choke(peer_id)
                    # Hạ depth về 1 để không bơm thêm REQUEST khi peer đang choke.
                    target_depth = 1
                    if time.monotonic() >= choke_deadline:
                        return False
                    continue

                # Tránh lỗi bool == int (True == 1) và từ chối phản hồi sai thứ tự FIFO.
                resp_piece_idx = response.get("piece_index")
                if (
                    resp_type != MessageType.PIECE.value
                    or not isinstance(resp_piece_idx, int)
                    or isinstance(resp_piece_idx, bool)
                    or resp_piece_idx != expected_piece_idx
                ):
                    session_failed = True
                    return False

                data = self._extract_piece_bytes(response)
                if data is None:
                    session_failed = True
                    return False
                if not self.piece_manager.write_piece(expected_piece_idx, data):
                    session_failed = True
                    return False

                pending.popleft()
                self._release_pieces([expected_piece_idx])
                have_deadline = time.monotonic() + self.HAVE_WAIT
                self._set_path(path)
                elapsed = max(time.perf_counter() - started, 1e-6)
                selector.record_success(peer_id, len(data), elapsed)
                self._mark_encrypted(sock)
                target_depth = self.TCP_PIPELINE_DEPTH
                self._record_rate(peer_id, len(data))
                if self.peer_node:
                    self.peer_node.record_download(peer_id, len(data))
                print(f"[TransferEngine {self.peer_id}] Piece {expected_piece_idx} ✓ {path} "
                      f"({self.piece_manager.progress_percentage():.1f}%)")
                if self.peer_node:
                    self.peer_node.broadcast_have(expected_piece_idx)

            return self.piece_manager.is_complete()
        except (OSError, EOFError, ValueError) as exc:
            session_failed = True
            if self.is_running and not self.piece_manager.is_complete():
                print(f"[TransferEngine {self.peer_id}] Đường {path} tới {peer_id} lỗi: {exc}")
            return False
        finally:
            self._release_pieces([index for index, _ in pending])
            with self.lock:
                self.connected_peers.pop(peer_id, None)
            # Tối đa 1 lần record_failure cho cả phiên lỗi; khi dừng gọn chỉ release slot.
            failure_recorded = False
            while pending:
                pending.popleft()
                if session_failed and self.is_running and not failure_recorded:
                    selector.record_failure(peer_id)
                    failure_recorded = True
                else:
                    selector.release_request(peer_id)
            connection.close()
            sock.close()

    def _find_udp_peer(self, peers: List[Dict]) -> Optional[str]:
        """
        Tìm một seeder đã thông UDP; chưa có thì nhờ tracker cho hai bên đục lỗ ngầm.

        Không chờ kết quả nên được gọi lặp lại trong lúc đường khác đang tải. Mỗi lúc chỉ đục lỗ
        tới một peer vì ``HolePunchManager`` làm tuần tự; xếp hàng thì hai bên lệch giờ nhau.
        NAT đối xứng (``NATType.SYMMETRIC``) được bỏ qua.

        Args:
            peers: Danh sách peer nhận được từ tracker.

        Returns:
            ``peer_id`` của seeder đã đục lỗ UDP thành công, hoặc ``None`` nếu chưa có.
        """
        if not (self.nat_info and self.udp_transfer and self.signal_channel
                and self.signal_channel.is_connected):
            return None
        if self.nat_info.nat_type == NATType.SYMMETRIC:
            return None
        candidates = [p["peer_id"] for p in peers if isinstance(p.get("peer_id"), str)
                      and p.get("left") == 0
                      and isinstance(p.get("udp_port"), int) and p["udp_port"] > 0]
        now = time.monotonic()
        due = []
        manager = self.udp_transfer.manager
        for peer_id in self._selectors["DIRECT_UDP"].available_peers(candidates):
            # Đường im lâu (như khi tạm dừng) thì NAT có thể đã đóng lỗ: đục lại, đừng chờ hết giờ trên lỗ cũ.
            if (manager.get_endpoint(peer_id)
                    and now - manager.last_heard(peer_id) < manager.KEEPALIVE_INTERVAL):
                self._punch_busy_until = 0.0
                return peer_id
            if now >= self._next_punch_attempt.get(peer_id, 0.0):
                due.append(peer_id)
        if due and now >= self._punch_busy_until:
            peer_id = min(due, key=lambda p_id: self._punch_attempts.get(p_id, 0))
            attempt = self._punch_attempts[peer_id] = self._punch_attempts.get(peer_id, 0) + 1
            self._punch_busy_until = now + self.PUNCH_RETRY_INTERVAL
            self._next_punch_attempt[peer_id] = now + (
                self.PUNCH_RETRY_INTERVAL if attempt < 3 else self.PUNCH_SLOW_INTERVAL)
            print(f"[TransferEngine {self.peer_id}] Thử DIRECT_UDP tới {peer_id}, lần {attempt}")
            self._request_punch(peer_id)
        return None

    def _udp_delivers(self, peer_id: str) -> bool:
        """Phiên UDP tới peer đã tải được mảnh và vẫn còn gói tới trong vài giây gần đây."""
        with self.lock:
            if peer_id not in self._udp_peers:
                return False
        silence = time.monotonic() - self.udp_transfer.manager.last_heard(peer_id)
        return silence < self.UDP_SILENCE_LIMIT

    def _download_udp_session(self, peer_id: str | List[str]) -> bool:
        if self.udp_transfer is None:
            return False
        peer_ids = [peer_id] if isinstance(peer_id, str) else list(dict.fromkeys(peer_id))
        if not peer_ids:
            return False
        print(f"[TransferEngine {self.peer_id}] DIRECT_UDP: {len(peer_ids)} peer, "
              f"{self.udp_parallel} mảnh song song")
        selector = self._selectors["DIRECT_UDP"]
        everything = [True] * self.piece_manager.num_pieces  # Chỉ tải UDP từ seeder
        cancel = threading.Event()
        network = self.nat_info  # Client thay bằng đối tượng mới khi máy đổi mạng
        held: set[int] = set()
        started = time.monotonic()
        verified_bytes = 0
        failed = False
        active = {}

        with ThreadPoolExecutor(max_workers=self.udp_parallel,
                                thread_name_prefix="udp-piece") as pool:
            def submit(piece_index: int, attempt: int) -> bool:
                size = self._piece_size(piece_index)
                candidates = [(pid, {}) for pid in peer_ids]
                selected = None
                deadline = time.monotonic() + 2.0
                while self.is_running and time.monotonic() < deadline:
                    selected = selector.select_peer(candidates, size)
                    if selected is not None:
                        break
                    time.sleep(0.05)
                if selected is None:
                    return False
                chosen_id = selected[0]
                future = pool.submit(self.udp_transfer.request_piece,
                                     chosen_id, self.info_hash, piece_index, size,
                                     cancel_event=cancel)
                active[future] = (piece_index, attempt, chosen_id, time.perf_counter())
                return True

            def refill() -> bool:
                """Nhận thêm mảnh cho đủ số tải song song; False khi phải bỏ phiên."""
                while len(active) < self.udp_parallel:
                    piece_index = self._claim_piece(everything, held)
                    if piece_index is None:
                        return True
                    held.add(piece_index)
                    if not submit(piece_index, 1):
                        return False
                return True

            failed = not refill()
            while active and self.is_running and not self.piece_manager.is_complete():
                if self.nat_info is not network:
                    failed = True  # Lỗ NAT cũ đã chết: bỏ ngay để đục lại, không chờ hết giờ từng mảnh
                    break
                done, _ = wait(active, timeout=0.2, return_when=FIRST_COMPLETED)
                for future in done:
                    piece_index, attempt, chosen_id, request_started = active.pop(future)
                    try:
                        data = future.result()
                    except Exception as exc:
                        print(f"[TransferEngine {self.peer_id}] DIRECT_UDP mảnh "
                              f"{piece_index} lỗi: {exc}")
                        data = None
                    if not self.is_running:
                        selector.record_failure(chosen_id)
                        break
                    if data is not None and self.piece_manager.write_piece(piece_index, data):
                        held.discard(piece_index)
                        self._release_pieces([piece_index])
                        with self.lock:
                            self._udp_peers.add(chosen_id)
                        self._set_path("DIRECT_UDP")
                        elapsed = max(time.perf_counter() - request_started, 1e-6)
                        selector.record_success(chosen_id, len(data), elapsed)
                        self.path_encrypted = (self.encrypt
                                               or chosen_id not in self.udp_transfer.plain_peers)
                        self._record_rate(chosen_id, len(data))
                        verified_bytes += len(data)
                        if self.peer_node:
                            self.peer_node.record_download(chosen_id, len(data))
                            self.peer_node.broadcast_have(piece_index)
                        print(f"[TransferEngine {self.peer_id}] Piece {piece_index} ✓ DIRECT_UDP "
                              f"({self.piece_manager.progress_percentage():.1f}%)")
                        if not refill():
                            failed = True
                    else:
                        selector.record_failure(chosen_id)
                        if attempt < 3:
                            print(f"[TransferEngine {self.peer_id}] DIRECT_UDP mảnh "
                                  f"{piece_index} thất bại, thử {attempt}/3")
                            if not submit(piece_index, attempt + 1):
                                failed = True
                        else:
                            failed = True
                            break
                if failed:
                    break
            if active:
                cancel.set()
                for future, (_, _, chosen_id, _) in list(active.items()):
                    future.cancel()
                    selector.record_failure(chosen_id)
                active.clear()
        self._release_pieces(held)
        with self.lock:
            self._udp_peers.difference_update(peer_ids)

        elapsed = time.monotonic() - started
        rate = verified_bytes * 8 / 1_000_000 / elapsed if elapsed > 0 else 0
        print(f"[TransferEngine {self.peer_id}] DIRECT_UDP đã xác minh "
              f"{verified_bytes / 1_048_576:.2f} MiB trong {elapsed:.2f} giây "
              f"({rate:.1f} Mbps)")
        if failed and self.is_running and self.transport == "auto":
            print(f"[TransferEngine {self.peer_id}] DIRECT_UDP bị đứt; chuyển RELAY")
        return not failed and self.is_running and self.piece_manager.is_complete()

    def _auto_udp_session(self, peer_id: str) -> None:
        """Tải qua UDP tới khi xong hoặc đứt; đứt hẳn thì bỏ endpoint cũ để đục lỗ lại từ đầu."""
        received = self._received_from(peer_id)
        self._download_udp_session(peer_id)
        if self.is_running and not self.piece_manager.is_complete():
            if self._received_from(peer_id) > received:
                self._punch_attempts.pop(peer_id, None)  # Đường từng tốt: thử lại nhanh
            manager = self.udp_transfer.manager
            if time.monotonic() - manager.last_heard(peer_id) >= self.UDP_SILENCE_LIMIT:
                manager.forget_endpoint(peer_id)
                self._selectors["DIRECT_UDP"].forget_peer(peer_id)

    def _received_from(self, peer_id: str) -> int:
        """Số byte hợp lệ đã nhận từ peer qua mọi đường."""
        with self.lock:
            meter = self.peer_meters.get(peer_id)
        return meter.total if meter else 0

    def _auto_peer_loop(self, peer: Dict, use_relay: bool) -> None:
        """
        Tải từ một peer qua TCP: nối thẳng nếu được, không thì qua relay ngay, không chờ đục lỗ.

        Relay nhường khi UDP tới peer này đã tải được mảnh và chạy lại khi UDP im lặng. Luồng
        kết thúc khi peer không đưa thêm được gì; ``_auto_worker_loop`` thử lại ở lượt sau.

        Args:
            peer: Thông tin peer từ tracker.
            use_relay: Được dùng relay tới peer này khi không nối thẳng được.

        Returns:
            None.
        """
        sock = None
        peer_id, ip, port = peer["peer_id"], peer.get("ip"), peer.get("port")
        try_direct = isinstance(port, int) and 1 <= port <= 65535 and self._should_try_direct_tcp(peer)
        try:
            while self.is_running and not self.piece_manager.is_complete():
                if self._udp_delivers(peer_id):
                    time.sleep(0.25)
                    continue
                received = self._received_from(peer_id)
                sock, path = None, "DIRECT_TCP"
                if try_direct:
                    sock = self._connect_and_handshake(ip, port, timeout=self.DIRECT_TCP_PROBE_TIMEOUT)
                    if not self.is_running:
                        break
                if sock is None:
                    if not use_relay:
                        break
                    try_direct, path = False, "RELAY"
                    print(f"[TransferEngine {self.peer_id}] Chưa có đường thẳng tới {peer_id}; chuyển RELAY")
                    sock = self._open_relay(peer_id)
                    secure = self._handshake_existing_socket(sock)
                    if secure is None:
                        raise ConnectionError("Handshake qua relay thất bại")
                    sock = secure
                self._download_tcp_session(sock, peer_id, path)
                if self._received_from(peer_id) == received and not self._udp_delivers(peer_id):
                    break
        except (OSError, EOFError, ValueError) as exc:
            if self.is_running and not self.piece_manager.is_complete():
                print(f"[TransferEngine {self.peer_id}] RELAY tới {peer_id} lỗi: {exc}")
            if isinstance(exc, RelayFullError):
                self._relay_full = True
                return
        finally:
            if sock is not None:
                sock.close()
        if self.is_running and not self.piece_manager.is_complete():
            self._selectors["RELAY"].record_failure(peer_id)  # Lượt sau ưu tiên peer khác

    def _auto_worker_loop(self) -> None:
        """
        Tải từ nhiều seeder cùng lúc, mỗi peer một luồng ``_auto_peer_loop`` (tối đa ``max_workers``).

        Dữ liệu chạy ngay qua ``DIRECT_TCP`` hoặc ``RELAY``; trong lúc đó UDP được đục lỗ ngầm,
        thông tới peer nào thì phiên UDP của peer đó thay relay.

        Args:
            Không có.

        Returns:
            None.
        """
        peers: List[Dict] = []
        while self.is_running and not self.piece_manager.is_complete():
            peers = self._discover_peers()
            if peers:
                break
            time.sleep(2.0)
        if self.nat_info and self.nat_info.nat_type == NATType.SYMMETRIC:
            print(f"[TransferEngine {self.peer_id}] NAT đối xứng (SYMMETRIC); không thử DIRECT_UDP")

        streams: Dict[str, threading.Thread] = {}
        udp_sessions: Dict[str, threading.Thread] = {}
        no_progress = 0
        while self.is_running and not self.piece_manager.is_complete() and no_progress < 10:
            before = self.piece_manager.completed_pieces_count()
            self._relay_full = False
            ranked = self._selectors["RELAY"].rank_peers(
                [(p["peer_id"], p) for p in peers if isinstance(p.get("peer_id"), str)],
                max(1, self.piece_manager.piece_length))
            # Seeder trước, trong nhóm giữ thứ hạng. Peer có "source" là do PEX hoặc nhớ từ trước, tracker
            # vừa rồi không trả về nên có thể đã rời đi: xếp cuối.
            ranked.sort(key=lambda item: ("source" in item[1], item[1].get("left") != 0))
            has_seeder = any(p.get("left") == 0 and "source" not in p for _, p in ranked)
            chosen = {p_id: p for p_id, p in ranked if p_id in streams}
            for p_id, peer in ranked:
                if p_id not in streams and len(streams) < self.max_workers:
                    chosen[p_id] = peer
                    # Chỗ trên relay có hạn: còn seeder thì không relay tới máy đang tải dở như mình.
                    use_relay = peer.get("left") == 0 or not has_seeder
                    streams[p_id] = threading.Thread(target=self._auto_peer_loop,
                                                     args=(peer, use_relay), daemon=True)
                    streams[p_id].start()

            round_end = time.monotonic() + self.HEARTBEAT_INTERVAL
            while self.is_running and not self.piece_manager.is_complete():
                time.sleep(0.25)
                streams = {p_id: t for p_id, t in streams.items() if t.is_alive()}
                udp_sessions = {p_id: t for p_id, t in udp_sessions.items() if t.is_alive()}
                with self.lock:
                    direct = {p_id for p_id, info in self.connected_peers.items()
                              if info.get("path") == "DIRECT_TCP"}
                udp_peer = self._find_udp_peer([p for p_id, p in chosen.items()
                                                if p_id not in udp_sessions and p_id not in direct])
                if udp_peer and not self.piece_manager.is_complete():
                    udp_sessions[udp_peer] = threading.Thread(target=self._auto_udp_session,
                                                              args=(udp_peer,), daemon=True)
                    udp_sessions[udp_peer].start()
                if not (streams or udp_sessions) or time.monotonic() >= round_end:
                    break
                if not self._relay_full and any(p.get("left") == 0 and "source" not in p and p_id not in streams
                                                for p_id, p in chosen.items()):
                    round_end = min(round_end, time.monotonic() + 2.0)  # Mất một seeder: thử lại sớm

            if streams or udp_sessions or self.piece_manager.completed_pieces_count() > before:
                no_progress = 0
            elif self.tracker_ok is not False and not self._relay_full:
                no_progress += 1  # Mất mạng hay relay hết chỗ thì chờ tiếp, không tính là hỏng
            if self.is_running and not self.piece_manager.is_complete() and no_progress < 10:
                if not (streams or udp_sessions):
                    time.sleep(2.0)
                peers = self._discover_peers()

        if self.is_running and not self.piece_manager.is_complete():
            print(f"[TransferEngine {self.peer_id}] Không tải được qua RELAY sau 10 lượt")
            self.is_running = False
        self._close_auto_sockets()
        for thread in (*streams.values(), *udp_sessions.values()):
            thread.join(timeout=2.0)

    def _worker_loop(self, worker_id: int) -> None:
        """Worker chọn piece, tải piece và tự quản lý các socket của mình."""
        # Connection riêng của worker: { peer_id: PeerConnection }.
        # Choking vẫn tính theo peer_id, không tính theo số socket.
        my_conns: Dict[str, PeerConnection] = {}

        while self.is_running and not self.piece_manager.is_complete():
            with self.lock:
                peer_bitfields = {p_id: info["bitfield"] for p_id, info in self.connected_peers.items()}
                missing = [p for p in self.piece_manager.missing_pieces() if p not in self.in_flight_pieces]

            if not peer_bitfields:
                peers = self._discover_peers()
                if peers:
                    self._update_peer_connections(peers)
                if not self.connected_peers:
                    time.sleep(2.0)
                continue

            if not missing:
                # Tất cả mảnh còn thiếu đang được các worker khác tải (in-flight)
                time.sleep(0.2)
                continue

            # Chỉ chọn mảnh mà ít nhất một peer ĐANG DÙNG ĐƯỢC có giữ. Nếu không,
            # mảnh chỉ nằm ở peer đã rời mạng / đang bị backoff sẽ bị chọn lại liên
            # tục và chặn các mảnh khác (head-of-line blocking, rõ nhất với Sequential).
            # Độ hiếm vẫn đếm trên mọi peer đã biết.
            usable = self.peer_selector.available_peers(list(peer_bitfields))
            missing = [
                p for p in missing
                if any(p < len(peer_bitfields[q]) and peer_bitfields[q][p] for q in usable)
            ]
            target_piece = choose_next_piece(missing, peer_bitfields, strategy=self.strategy)
            if target_piece is None:
                time.sleep(0.3)
                continue

            # Nhận quyền tải piece trong cùng lock để hai worker không lấy trùng.
            with self.lock:
                already_taken = target_piece in self.in_flight_pieces
                if not already_taken:
                    self.in_flight_pieces.add(target_piece)
            if already_taken:
                time.sleep(0.05)
                continue

            # Bị CHOKE chỉ làm request này thất bại; Peer vẫn được giữ lại để thử sau.
            try:
                success = self._download_piece(target_piece, my_conns)
            except Exception as e:
                # Lưới an toàn: lỗi bất ngờ không được làm chết worker
                print(f"[Worker-{worker_id}] Lỗi không mong muốn khi tải piece {target_piece}: {e}")
                success = False

            with self.lock:
                self.in_flight_pieces.discard(target_piece)

            if not success:
                # Peer lỗi/CHOKE đã bị PeerSelector tạm loại bằng cooldown/backoff.
                time.sleep(0.05)

        # Đóng các connection do worker sở hữu khi worker kết thúc.
        for connection in my_conns.values():
            connection.close()
            with self.lock:
                self._worker_connections.discard(connection)

    def _download_piece(self, piece_index: int, my_conns: Dict[str, PeerConnection]) -> bool:
        """
        Tải một mảnh bằng connection riêng của worker (hỗ trợ PIECE nhị phân và Base64 cũ).

        ``my_conns`` có dạng ``{peer_id: PeerConnection}`` và không được
        dùng chung giữa các worker; slot choking vẫn được tính theo peer_id.

        Mỗi request đã reserve trong PeerSelector được kết thúc ĐÚNG MỘT lần
        bằng record_success / record_choke / record_failure (qua _fail).

        Args:
            piece_index: Chỉ số mảnh cần tải.
            my_conns: Bản đồ connection thuộc riêng worker hiện tại.

        Returns:
            True nếu tải, xác minh SHA-256 và ghi mảnh thành công; ngược lại False.
        """
        with self.lock:
            available_peers = [
                (p_id, info) for p_id, info in self.connected_peers.items()
                if piece_index < len(info["bitfield"]) and info["bitfield"][piece_index]
            ]

        if not available_peers:
            return False

        # Selector chọn trong các peer có piece này và reserve một request.
        piece_size = self._piece_size(piece_index)
        selected = self.peer_selector.select_peer(available_peers, piece_size)
        if selected is None:
            return False
        p_id, p_info = selected
        ip   = p_info["ip"]
        port = p_info["port"]

        # Tái sử dụng connection của worker; nếu chưa có thì handshake và báo interested.
        connection = my_conns.get(p_id)
        if connection is None:
            connection = self._create_connection(p_id, ip, port)
            if connection is None:
                return self._fail(p_id, my_conns)
            try:
                interested_ok = connection.send_interested()
            except Exception:
                interested_ok = False
            if not interested_ok:
                connection.close()
                return self._fail(p_id, my_conns)
            my_conns[p_id] = connection
            with self.lock:
                self._worker_connections.add(connection)

        # ── Giai đoạn 1+2: Gửi REQUEST và nhận phản hồi ──────────────────
        try:
            connection.set_timeout(45.0)
            # perf_counter() chính xác tới micro giây trên mọi hệ điều hành
            # (time.monotonic() trên Windows chỉ ~15,6 ms → piece nhanh đo ra 0s).
            request_started = time.perf_counter()
            resp = connection.request_piece(piece_index)
            request_elapsed = max(time.perf_counter() - request_started, 1e-6)
        except socket.timeout:
            # Peer chậm nhưng chưa chắc đã chết: chỉ bỏ connection này để lần sau tạo lại.
            return self._fail(p_id, my_conns, drop_conn=True)
        except (EOFError, OSError):
            # Peer đóng kết nối / lỗi mạng → coi là peer chết, báo lên Tracker.
            return self._fail(p_id, my_conns, drop_conn=True, dead=True)
        except Exception:
            # JSON hỏng / sai định dạng → peer gửi dữ liệu sai, luồng tin không còn tin cậy.
            return self._fail(p_id, my_conns, drop_conn=True, bad_data=True)

        if not resp:
            return self._fail(p_id, my_conns, drop_conn=True, dead=True)

        # ── Giai đoạn 3: Kiểm tra loại phản hồi ──────────────────────────
        resp_type = resp.get("type")

        if resp_type == MessageType.CHOKE.value:
            # CHOKE là trạng thái tạm thời của Tit-for-Tat, không phải lỗi.
            self.peer_selector.record_choke(p_id)
            return False

        if resp_type == MessageType.ERROR.value:
            # Peer không đọc được piece này ở phía họ; không tính là gửi sai dữ liệu.
            return self._fail(p_id, my_conns)

        if resp_type != MessageType.PIECE.value:
            return self._fail(p_id, my_conns, bad_data=True)

        if resp.get("piece_index") != piece_index:
            # Luồng tin bị lệch → bỏ connection này
            return self._fail(p_id, my_conns, drop_conn=True, bad_data=True)

        # ── Giai đoạn 4: Trích xuất dữ liệu mảnh (nhị phân hoặc Base64 cũ) ──
        piece_data = self._extract_piece_bytes(resp)
        if piece_data is None:
            return self._fail(p_id, my_conns, bad_data=True)

        # ── Giai đoạn 5: Ghi mảnh (kèm kiểm tra SHA-256) ─────────────────
        try:
            written = self.piece_manager.write_piece(piece_index, piece_data)
        except OSError as e:
            # Lỗi ổ đĩa phía mình, không phải lỗi của peer.
            print(f"[TransferEngine {self.peer_id}] Lỗi ghi piece {piece_index}: {e}")
            return self._fail(p_id, my_conns)

        if not written:
            # SHA-256 không khớp → peer gửi dữ liệu hỏng
            return self._fail(p_id, my_conns, bad_data=True)

        # ── Thành công ───────────────────────────────────────────────────
        # Chỉ cập nhật tốc độ sau khi dữ liệu đã ghi và xác minh thành công.
        self.peer_selector.record_success(p_id, len(piece_data), request_elapsed)
        self._record_rate(p_id, len(piece_data))
        self._set_path("DIRECT_TCP")
        self._mark_encrypted(getattr(my_conns.get(p_id), "socket", None))
        if self.peer_node:
            # PeerNode dùng số liệu này để xếp hạng regular unchoking.
            self.peer_node.record_download(p_id, len(piece_data))
        print(f"[Worker-{self.peer_id}] Piece {piece_index} ✓ ← {p_id} "
              f"({self.piece_manager.progress_percentage():.1f}%)")
        if self.peer_node:
            self.peer_node.broadcast_have(piece_index)
        return True

    def _fail(self, p_id: str, my_conns: Dict[str, PeerConnection], *,
              drop_conn: bool = False, bad_data: bool = False, dead: bool = False) -> bool:
        """
        Kết thúc một request thất bại (release reserve trong PeerSelector đúng một lần).

        drop_conn: đóng connection của worker tới peer này (lần sau tạo lại).
        bad_data : tính 1 lần gửi sai dữ liệu; đủ ngưỡng thì ngắt peer.
        dead     : peer chết → ngắt ngay và báo cáo lên Tracker.
        Luôn trả về False để có thể viết `return self._fail(...)`.
        """
        self.peer_selector.record_failure(p_id)
        if drop_conn:
            self._drop_worker_connection(p_id, my_conns)
        if dead:
            self._disconnect_peer(p_id)
        elif bad_data:
            self._record_bad_data(p_id)
        return False

    def _drop_worker_connection(self, p_id: str, my_conns: Dict[str, PeerConnection]) -> None:
        """Đóng connection của worker hiện tại tới peer p_id."""
        connection = my_conns.pop(p_id, None)
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
            with self.lock:
                self._worker_connections.discard(connection)

    def _record_rate(self, p_id: str, byte_count: int) -> None:
        """Cập nhật bộ đo tốc độ tổng và theo peer (chỉ dùng cho giao diện)."""
        self.download_meter.add(byte_count)
        with self.lock:
            meter = self.peer_meters.setdefault(p_id, RateMeter())
        meter.add(byte_count)

    def _piece_size(self, piece_index: int) -> int:
        """Trả về kích thước thực tế của piece, kể cả piece cuối."""
        if piece_index == self.piece_manager.num_pieces - 1:
            # Piece cuối có thể nhỏ hơn piece_length chuẩn.
            return self.piece_manager.file_size - (
                piece_index * self.piece_manager.piece_length
            )
        return self.piece_manager.piece_length

    def _on_peer_have(self, remote_peer_id: str, piece_index: int) -> None:
        """Cập nhật bitfield khi nhận thông báo HAVE từ peer từ xa."""
        with self.lock:
            if remote_peer_id in self.connected_peers:
                bf = self.connected_peers[remote_peer_id]["bitfield"]
                if 0 <= piece_index < len(bf):
                    bf[piece_index] = True

    def _create_connection(self, peer_id: str, ip: str, port: int,
                           timeout: float = 5.0) -> Optional[PeerConnection]:
        """Tạo PeerConnection và thực hiện handshake với Peer từ xa.

        recv_msg/send_msg giờ ném exception khi lỗi, nên bọc try để
        lỗi mạng không làm chết luồng gọi (worker / announce).
        """
        connection = PeerConnection(
            local_peer_id=self.peer_id,
            remote_peer_id=peer_id,
            info_hash=self.info_hash,
            ip=ip,
            port=port,
            on_have=self._on_peer_have,
            encrypt=self.encrypt,
        )
        try:
            if connection.connect(timeout=timeout) and self._has_expected_piece_count(connection):
                self.pex.mark_connected(peer_id)
                return connection
        except Exception:
            pass
        self.pex.mark_failed(peer_id)
        try:
            connection.close()
        except Exception:
            pass
        return None

    def _has_expected_piece_count(self, connection: PeerConnection) -> bool:
        """Bitfield nhận từ mạng phải có đúng số mảnh ghi trong metadata."""
        received = len(connection.bitfield)
        expected = self.piece_manager.num_pieces
        if received == expected:
            return True
        print(f"[TransferEngine {self.peer_id}] Từ chối Peer {connection.remote_peer_id}: "
              f"BITFIELD có {received} mảnh, cần {expected}")
        return False

    def _record_bad_data(self, p_id: str, max_strikes: int = MAX_BAD_DATA_STRIKES) -> None:
        """
        Ghi nhận 1 lần peer gửi sai dữ liệu (sai type, sai piece_index, sai Base64, SHA-256 fail...).
        Khi đạt ngưỡng max_strikes thì tự động ngắt kết nối peer đó.
        """
        with self.lock:
            info = self.connected_peers.get(p_id)
            if info is None:
                return  # Peer đã bị xóa trước đó
            info["bad_data_count"] = info.get("bad_data_count", 0) + 1
            count = info["bad_data_count"]

        if count >= max_strikes:
            print(
                f"[TransferEngine {self.peer_id}] Peer {p_id} gửi sai dữ liệu "
                f"{count} lần (ngưỡng {max_strikes}) → Ngắt kết nối."
            )
            self._disconnect_peer(p_id)
        else:
            print(
                f"[TransferEngine {self.peer_id}] Peer {p_id} gửi sai dữ liệu "
                f"(lần {count}/{max_strikes})."
            )

    def _disconnect_peer(self, p_id: str) -> None:
        """
        Xóa peer khỏi danh sách đang dùng, đưa vào blacklist tạm (failed_peers)
        và hàng chờ báo cáo lên Tracker ở lần ANNOUNCE tiếp theo.

        Connection của từng worker tới peer này sẽ tự bị đóng khi worker
        dùng lại và gặp lỗi, hoặc khi worker kết thúc.
        """
        with self.lock:
            if self.connected_peers.pop(p_id, None) is None:
                return  # Đã bị worker khác ngắt trước đó
            self.failed_peers[p_id] = time.time()
            self.pending_bad_reports.add(p_id)
        print(f"[TransferEngine {self.peer_id}] Ngắt Peer {p_id}, sẽ báo cáo lên Tracker.")

    def _save_progress(self) -> None:
        """Lưu tiến độ tải (.progress.json) hỗ trợ Resume download."""
        try:
            data = {
                "info_hash": self.info_hash,
                "num_pieces": self.piece_manager.num_pieces,
                "bitfield_hex": pack_bitfield(self.piece_manager.get_bitfield()).hex(),
                "timestamp": time.time()
            }
            with open(self.progress_file, "w") as f:
                json.dump(data, f)
        except Exception:
            pass

    def _remove_progress_file(self) -> None:
        if os.path.exists(self.progress_file):
            try:
                os.remove(self.progress_file)
            except Exception:
                pass
    
    def _load_progress(self) -> None:
        """
        Khôi phục tiến độ tải bằng cách xác minh dữ liệu thực trên đĩa.

        Chỉ bỏ qua bước băm SHA-256 khi file đích vừa được tạo rỗng và chưa có
        tệp ``.progress.json``; mọi trường hợp còn lại đều xác minh toàn bộ mảnh.

        Args:
            Không có.

        Returns:
            None.
        """
        if self.piece_manager.is_new_file and not os.path.exists(self.progress_file):
            print("[TransferEngine] File tải mới chưa có progress; bỏ qua kiểm tra SHA-256 file rỗng")
            return
        self.piece_manager.verify_all_pieces()
        count = self.piece_manager.completed_pieces_count()
        print(f"[TransferEngine] Đã xác minh trên đĩa: {count}/{self.piece_manager.num_pieces} mảnh")


    def snapshot(self) -> Dict:
        """Ảnh chụp trạng thái tải cho giao diện (chỉ đọc, không đổi logic tải)."""
        pm = self.piece_manager
        have = pm.completed_pieces_count()
        # Piece cuối có thể nhỏ hơn; tính byte đã có chính xác theo từng piece.
        downloaded_bytes = sum(self._piece_size(i) for i, ok in enumerate(pm.bitfield) if ok)
        speed = self.download_meter.rate()
        left_bytes = pm.file_size - downloaded_bytes
        eta = (left_bytes / speed) if speed > 0 and left_bytes > 0 else None

        with self.lock:
            peers = []
            active = dict(self.connected_peers)
            for p_id in self._udp_peers:
                ip, port = self.udp_transfer.manager.get_endpoint(p_id) or ("", 0)
                active[p_id] = {"bitfield": [True] * pm.num_pieces, "ip": ip, "port": port}
            for p_id, info in active.items():
                bf = info.get("bitfield") or []
                meter = self.peer_meters.get(p_id)
                peers.append({
                    "peer_id": p_id,
                    "ip": info.get("ip"),
                    "port": info.get("port"),
                    "have": sum(1 for b in bf if b),
                    "rate": meter.rate() if meter else 0.0,
                    "received": meter.total if meter else 0,
                    "bad_data": info.get("bad_data_count", 0),
                })
            in_flight_pieces = sorted(self.in_flight_pieces)
            in_flight = len(in_flight_pieces)

        peers.sort(key=lambda p: (-p["rate"], p["peer_id"]))
        return {
            "info_hash": self.info_hash,
            "name": pm.info.get("name", ""),
            "file_size": pm.file_size,
            "num_pieces": pm.num_pieces,
            "have_pieces": have,
            "progress": round(pm.progress_percentage(), 1),
            "downloaded_bytes": downloaded_bytes,
            "download_rate": speed,
            "eta_seconds": eta,
            "peers": peers,
            "in_flight": in_flight,
            "in_flight_pieces": in_flight_pieces,
            "running": self.is_running,
            "blocked": self.blocked_by_tracker,
            "tracker_ok": self.tracker_ok,
            "trackers": self.tracker_pool.status(),
            "pex_peers": sum(1 for p in self.pex.known_peers() if p.get("source") == "pex"),
            "path": self.current_path,
            "encrypted": self.path_encrypted,
        }

    def stop(self) -> None:
        was_running = self.is_running
        self.is_running = False
        # Lưu bitfield khi dừng để giao diện biết tiến độ tải dở (preview_meta).
        # Engine chưa kịp chạy thì chỉ tạo file mới, không ghi đè tiến độ cũ bằng bitfield rỗng.
        if (not self.piece_manager.is_complete()
                and (was_running or not os.path.exists(self.progress_file))):
            self._save_progress()
        self._announce_stop.set()
        self._close_auto_sockets()
        if self._announce_thread and self._announce_thread is not threading.current_thread():
            self._announce_thread.join()
        with self.lock:
            connections = list(self._worker_connections)
            self._worker_connections.clear()
            self.connected_peers.clear()
        for connection in connections:
            connection.close()
        for thread in self._worker_threads:
            if thread is not threading.current_thread():
                thread.join(timeout=2.0)
