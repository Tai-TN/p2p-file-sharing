import socket
import threading
import time
from typing import Dict, List, Optional, Tuple

from storage.piece_manager import PieceManager
from protocol.messages import (
    MessageType,
    send_msg,
    recv_msg,
    enable_tcp_nodelay,
    create_bitfield_msg,
    create_piece_msg,
    create_choke_msg,
    create_unchoke_msg,
    create_pex_msg,
)
from protocol.secure import SecureChannel, new_keypair
from .choking import ChokingManager
from .pex import PexManager
from .stats import RateMeter


class PeerNode:
    """
    Server TCP lắng nghe kết nối từ các Peer khác để phục vụ upload (chia sẻ mảnh).

    Thay vì chỉ phục vụ 1 file như cũ, giờ PeerNode lưu một bảng:
        { info_hash -> PieceManager }
    Khi Peer khác kết nối đến và gửi HANDSHAKE(info_hash), PeerNode tra bảng
    để tìm đúng PieceManager tương ứng và phục vụ yêu cầu mảnh của file đó.
    """

    def __init__(self, peer_id: str, host: str, port: int,
                 piece_manager: Optional[PieceManager] = None,
                 regular_slots: int = 2,
                 optimistic_slots: int = 1,
                 choking_interval: float = 20.0,
                 measurement_window: float = 30.0,
                 upload_rate_limit: Optional[float] = None,
                 encrypt: bool = True):
        self.peer_id = peer_id
        self.host = host
        self.port = port
        self.encrypt = encrypt

        # Bảng quản lý file: { info_hash: PieceManager }
        # Dùng lock riêng vì có thể được cập nhật từ nhiều thread
        self._piece_managers: Dict[str, PieceManager] = {}
        self._pm_lock = threading.Lock()

        # Nếu truyền vào sẵn 1 file thì đăng ký luôn
        if piece_manager is not None:
            info_hash = piece_manager.metainfo["info_hash"]
            self._piece_managers[info_hash] = piece_manager

        # Giới hạn tốc độ upload (byte/giây) để giả lập mạng thật khi thí nghiệm.
        # None = không giới hạn. Mọi kết nối dùng chung một "đường truyền", nên
        # gửi tuần tự qua _upload_lock (giống một card mạng có băng thông cố định).
        self.upload_rate_limit = upload_rate_limit
        self._upload_lock = threading.Lock()

        self.server_socket: Optional[socket.socket] = None
        self.is_running = False
        self._accept_thread: Optional[threading.Thread] = None
        self._choking_thread: Optional[threading.Thread] = None
        self._handler_threads: set[threading.Thread] = set()

        # Danh sách socket đang kết nối đến từ Peer khác: { addr: socket }
        self._active_sockets: Dict[int, socket.socket] = {}
        self._sock_lock = threading.Lock()
        # Mỗi socket cần một lock vì thread choking có thể gửi CHOKE/UNCHOKE
        # cùng lúc với thread upload đang gửi PIECE.
        self._send_locks: Dict[socket.socket, threading.Lock] = {}
        # Ánh xạ peer_id -> nhiều socket; nhiều worker không được chiếm nhiều slot.
        self._socket_peers: Dict[str, set[socket.socket]] = {}
        # Trạng thái CHOKE/UNCHOKE cuối cùng đã gửi trên từng socket.
        # None nghĩa là socket chưa nhận thông báo trạng thái nào.
        self._sent_choking_states: Dict[socket.socket, Optional[bool]] = {}
        # Chính sách quyết định Peer nào được upload và đo đóng góp của từng Peer.
        self._choking = ChokingManager(
            regular_slots=regular_slots,
            optimistic_slots=optimistic_slots,
            choking_interval=choking_interval,
            measurement_window=measurement_window,
        )

        # Số liệu upload cho giao diện.
        self.upload_meter = RateMeter()  # Tổng tốc độ upload của cả node.
        self._stats_lock = threading.Lock()
        # (info_hash, peer_id) -> RateMeter; peer đang kết nối theo từng file.
        self._file_upload_meters: Dict[Tuple[str, str], RateMeter] = {}
        self._file_upload_total: Dict[str, RateMeter] = {}
        self._file_peers: Dict[str, Dict[str, Dict]] = {}
        self._udp_peers: Dict[str, Dict] = {}  # peer_id -> ip, encrypted của peer tải qua UDP

        # Danh sách peer biết được theo từng file (PEX), dùng chung với TransferEngine.
        self._pex: Dict[str, PexManager] = {}
        self._pex_lock = threading.Lock()

    # ── PEX ───────────────────────────────────────────────────────────── #

    def pex_for(self, info_hash: str) -> PexManager:
        """PexManager của một file; TransferEngine và PeerNode của cùng máy dùng chung."""
        with self._pex_lock:
            manager = self._pex.get(info_hash)
            if manager is None:
                manager = PexManager(self.peer_id)
                self._pex[info_hash] = manager
            return manager

    def _handle_pex(self, conn, msg: Dict, info_hash: str, remote_peer_id: str,
                    addr: Tuple[str, int], via_relay: bool) -> None:
        """
        Trả lời một yêu cầu PEX: ghi nhận danh sách bên kia gửi, gửi lại danh sách của mình.
        Peer hỏi dày quá ``MIN_REQUEST_INTERVAL`` thì bị bỏ qua (chống spam).
        """
        pex = self.pex_for(info_hash)
        if not pex.allow_request_from(remote_peer_id):
            return
        pex.add_from_pex(msg.get("peers"))
        port = msg.get("port")
        if not via_relay and port:
            # Biết IP thật của bên hỏi từ socket, cổng do bên hỏi tự báo.
            pex.add_direct({"peer_id": remote_peer_id, "ip": addr[0], "port": port})
        self._send(conn, create_pex_msg(pex.peers_to_share(exclude=remote_peer_id)))

    # ── Quản lý file ──────────────────────────────────────────────────── #

    def add_file(self, info_hash: str, piece_manager: PieceManager) -> None:
        """Đăng ký một file mới vào PeerNode để phục vụ upload."""
        with self._pm_lock:
            self._piece_managers[info_hash] = piece_manager

    def get_piece_manager(self, info_hash: str) -> Optional[PieceManager]:
        with self._pm_lock:
            return self._piece_managers.get(info_hash)

    def remove_file(self, info_hash: str) -> bool:
        """Hủy đăng ký một file. Trả về True nếu file tồn tại và bị xóa."""
        # Gỡ file thì xóa luôn số liệu upload của file đó (thêm lại sẽ đếm từ 0).
        with self._stats_lock:
            self._file_upload_total.pop(info_hash, None)
            for key in [k for k in self._file_upload_meters if k[0] == info_hash]:
                del self._file_upload_meters[key]
        with self._pm_lock:
            if info_hash in self._piece_managers:
                del self._piece_managers[info_hash]
                return True
            return False

    # ── Khởi động / Dừng ─────────────────────────────────────────────── #

    def start_listening(self) -> None:
        """Mở cổng TCP và bắt đầu chấp nhận kết nối ngầm."""
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(64)
        self.server_socket.settimeout(1.0)
        self.is_running = True

        print(f"[PeerNode {self.peer_id}] Lắng nghe tại {self.host}:{self.port}")

        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()
        self._choking_thread = threading.Thread(target=self._choking_loop, daemon=True)
        self._choking_thread.start()

    def stop(self) -> None:
        """Đóng tất cả kết nối và server socket."""
        self.is_running = False

        with self._sock_lock:
            sockets = list(self._active_sockets.values())
            threads = list(self._handler_threads)
            self._active_sockets.clear()
            self._send_locks.clear()
            self._socket_peers.clear()
            self._sent_choking_states.clear()

        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()

        if self.server_socket:
            try:
                self.server_socket.close()
            except Exception:
                pass

        for thread in [self._accept_thread, self._choking_thread, *threads]:
            if thread and thread is not threading.current_thread():
                thread.join(timeout=2.0)
        print(f"[PeerNode {self.peer_id}] Đã dừng.")

    # ── Vòng lặp chấp nhận kết nối ───────────────────────────────────── #

    def _accept_loop(self) -> None:
        """Liên tục chấp nhận kết nối TCP mới và trao mỗi kết nối cho 1 thread xử lý."""
        while self.is_running:
            try:
                conn, addr = self.server_socket.accept()
                self.serve_socket(conn, addr)
            except socket.timeout:
                continue
            except OSError:
                break  # server_socket đã bị đóng (do stop())
            except Exception:
                if not self.is_running:
                    break

    # ── Xử lý từng kết nối Peer ─────────────────────────────────────── #

    def serve_socket(self, conn: socket.socket, addr: Tuple[str, int],
                     via_relay: bool = False) -> None:
        """
        Phục vụ một kết nối peer mới (direct TCP inbound hoặc socket đã ghép qua relay).

        Args:
            conn: Socket đã kết nối tới peer từ xa.
            addr: Bộ (ip, port) dùng để ghi nhận thống kê peer.
            via_relay: True nếu socket đi qua relay của tracker; đường này luôn mã hóa.

        Returns:
            None.
        """
        if not self.is_running:
            conn.close()
            return
        enable_tcp_nodelay(conn)
        thread = threading.Thread(target=self._handle_peer_connection,
                                  args=(conn, addr, via_relay), daemon=True)
        with self._sock_lock:
            self._handler_threads.add(thread)
        thread.start()

    def _handle_peer_connection(self, conn: socket.socket, addr: Tuple[str, int],
                                via_relay: bool = False) -> None:
        """
        Phục vụ 1 kết nối P2P theo giao thức:
          1. Nhận HANDSHAKE → tra info_hash → tìm PieceManager
          2. Gửi HANDSHAKE_RESPONSE + BITFIELD
          3. Lặp nhận REQUEST → gửi PIECE (hoặc bỏ qua KEEP_ALIVE)

        recv_msg ném EOFError/OSError khi peer ngắt kết nối; các lỗi đó
        được bắt ở except bên dưới và kết nối được dọn dẹp trong finally.
        """
        conn.settimeout(60.0)  # Tự đóng nếu Peer ngắt kết nối hoặc im lặng quá 60 giây

        key = id(conn)
        with self._sock_lock:
            self._active_sockets[key] = conn
            self._send_locks[conn] = threading.Lock()
            self._sent_choking_states[conn] = None

        remote_peer_id = None
        stats_info_hash = None
        try:
            # Bước 1: Nhận HANDSHAKE
            msg = recv_msg(conn)
            if not msg or msg.get("type") != MessageType.HANDSHAKE.value:
                return

            info_hash = msg.get("info_hash")
            remote_peer_id = msg.get("peer_id")
            if not remote_peer_id:
                return

            # Tra bảng tìm PieceManager tương ứng với file được yêu cầu
            with self._pm_lock:
                pm = self._piece_managers.get(info_hash)

            if pm is None:
                return  # Không có file này → đóng kết nối

            # Trao đổi khóa: thiếu hoặc sai pubkey thì từ chối, không cho rơi về bản rõ.
            private_key, my_pubkey = new_keypair()
            try:
                secure = SecureChannel(conn, private_key, msg.get("pubkey"),
                                       info_hash, is_initiator=False)
            except ValueError:
                return

            # Chỉ bỏ mã hóa khi cả hai máy cùng tắt và nối thẳng; qua relay luôn mã hóa.
            plain = not self.encrypt and not via_relay and msg.get("plain") is True

            # HANDSHAKE_RESPONSE vẫn là bản rõ vì máy kia chưa có khóa chung.
            response = {
                "type": MessageType.HANDSHAKE_RESPONSE.value,
                "info_hash": info_hash,
                "peer_id": self.peer_id,
                "pubkey": my_pubkey,
            }
            if plain:
                response["plain"] = True
            if not self._send(conn, response):
                return

            # Từ đây dùng kênh mã hóa (trừ khi plain): thay socket thô trong mọi bảng quản lý socket.
            # Chỉ thêm vào _socket_peers sau bước này, để luồng Tit-for-Tat không gửi
            # UNCHOKE dạng bản rõ lên kết nối.
            with self._sock_lock:
                if not plain:
                    send_lock = self._send_locks.pop(conn)
                    sent_state = self._sent_choking_states.pop(conn)
                    conn = secure
                    self._active_sockets[key] = conn
                    self._send_locks[conn] = send_lock
                    self._sent_choking_states[conn] = sent_state
                self._socket_peers.setdefault(remote_peer_id, set()).add(conn)
            self._choking.register_peer(remote_peer_id)

            # Ghi nhận peer đang kết nối cho file này (hiển thị trên giao diện).
            with self._stats_lock:
                entry = self._file_peers.setdefault(info_hash, {}).setdefault(
                    remote_peer_id, {"ip": addr[0], "sockets": 0}
                )
                entry["sockets"] += 1
                # Đường truyền cho giao diện.
                entry["path"] = "RELAY" if via_relay else "DIRECT_TCP"
                entry["encrypted"] = not plain
            stats_info_hash = info_hash

            # Bước 2: gửi BITFIELD
            self._send(conn, create_bitfield_msg(pm.get_bitfield()))

            # Bước 3: Vòng lặp phục vụ REQUEST
            while self.is_running:
                req = recv_msg(conn)
                if not req:
                    break  # Peer đóng kết nối hoặc timeout

                req_type = req.get("type")

                if req_type == MessageType.REQUEST.value:
                    piece_idx = req.get("piece_index")
                    # REQUEST ngầm thể hiện Peer đang interested. Trạng thái này
                    # được quản lý theo peer_id, không theo từng connection.
                    self._choking.set_interested(remote_peer_id, True)
                    self._choking.recalculate()
                    is_unchoked = self._choking.is_unchoked(remote_peer_id)
                    if not is_unchoked:
                        if self._send(conn, create_choke_msg()):
                            with self._sock_lock:
                                self._sent_choking_states[conn] = False
                        continue

                    # Chỉ gửi UNCHOKE khi trạng thái trên socket thay đổi
                    # hoặc socket chưa từng nhận trạng thái; không gửi lặp
                    # trong mọi REQUEST.
                    self._send_choking_state(conn, True)
                    if piece_idx is not None:
                        data = pm.read_piece(piece_idx)
                        if data:
                            # Ngủ theo từng lát ngắn (tối đa 0.1s) để phản hồi ngay khi đổi giới hạn
                            # hoặc dừng PeerNode, đồng thời không giữ _upload_lock quá lâu.
                            remaining = float(len(data))
                            while remaining > 0 and self.is_running:
                                limit = self.upload_rate_limit
                                if not limit or limit <= 0:
                                    break
                                chunk = min(remaining, max(1.0, limit * 0.1))
                                with self._upload_lock:
                                    time.sleep(chunk / limit)
                                remaining -= chunk
                            if not self.is_running:
                                break
                            # Chỉ tính đóng góp sau khi sendall thành công; không
                            # tính request hoặc piece đọc lỗi là upload hợp lệ.
                            if self._send(conn, create_piece_msg(piece_idx, data)):
                                self._choking.record_upload(remote_peer_id, len(data))
                                self._record_upload_stats(info_hash, remote_peer_id, len(data))
                        else:
                            self._send(conn, {"type": MessageType.ERROR.value, "piece_index": piece_idx})
                elif req_type == MessageType.INTERESTED.value:
                    self._choking.set_interested(remote_peer_id, True)
                    self._choking.recalculate()

                elif req_type == MessageType.NOT_INTERESTED.value:
                    self._choking.set_interested(remote_peer_id, False)

                elif req_type == MessageType.KEEP_ALIVE.value:
                    pass  # Không làm gì, chỉ để giữ kết nối sống

                elif req_type == MessageType.PEX.value:
                    self._handle_pex(conn, req, info_hash, remote_peer_id, addr, via_relay)

        except (EOFError, OSError, socket.timeout):
            pass  # Peer ngắt kết nối / timeout bình thường
        except Exception:
            pass  # Dữ liệu JSON không hợp lệ → đóng kết nối
        finally:
            if stats_info_hash and remote_peer_id:
                with self._stats_lock:
                    peers = self._file_peers.get(stats_info_hash, {})
                    entry = peers.get(remote_peer_id)
                    if entry is not None:
                        entry["sockets"] -= 1
                        if entry["sockets"] <= 0:
                            peers.pop(remote_peer_id, None)
            if remote_peer_id:
                with self._sock_lock:
                    peer_sockets = self._socket_peers.get(remote_peer_id)
                    if peer_sockets is not None:
                        peer_sockets.discard(conn)
                        if not peer_sockets:
                            self._socket_peers.pop(remote_peer_id, None)
                            self._choking.unregister_peer(remote_peer_id)
            with self._sock_lock:
                self._active_sockets.pop(key, None)
                self._send_locks.pop(conn, None)
                self._sent_choking_states.pop(conn, None)
                self._handler_threads.discard(threading.current_thread())
            try:
                conn.close()
            except Exception:
                pass

    def _send(self, sock: socket.socket, message: Dict) -> bool:
        """
        Gửi tuần tự các frame trên cùng một kết nối TCP.

        send_msg giờ ném OSError khi socket lỗi; bắt lại ở đây và trả về False
        để luồng choking (_choking_loop) không bị chết khi một peer rớt mạng.
        """
        with self._sock_lock:
            send_lock = self._send_locks.get(sock)
        if send_lock is None:
            return False
        with send_lock:
            try:
                return send_msg(sock, message)
            except (OSError, ValueError):
                return False

    def _choking_loop(self) -> None:
        """Định kỳ tính lại regular/optimistic slots và báo thay đổi cho Peer."""
        while self.is_running:
            time_to_wait = self._choking.choking_interval
            for _ in range(int(time_to_wait * 10)):
                if not self.is_running:
                    return
                threading.Event().wait(0.1)
            changed = self._choking.recalculate()
            self._sync_choking_messages(changed)

    def _send_choking_state(
        self,
        sock: socket.socket,
        is_unchoked: bool,
    ) -> None:
        """Gửi CHOKE/UNCHOKE một lần khi trạng thái của socket thay đổi."""
        with self._sock_lock:
            previous_state = self._sent_choking_states.get(sock)
        if previous_state is not None and previous_state == is_unchoked:
            return

        message = create_unchoke_msg() if is_unchoked else create_choke_msg()
        if self._send(sock, message):
            with self._sock_lock:
                self._sent_choking_states[sock] = is_unchoked

    def _sync_choking_messages(self, peer_ids: set[str]) -> None:
        """Chỉ chủ động báo UNCHOKE; CHOKE được trả lời khi Peer gửi REQUEST."""
        # Không gửi CHOKE chủ động: nếu CHOKE chen vào giữa REQUEST và PIECE,
        # phía tải sẽ bỏ đi và đọc nhầm PIECE cũ ở lần request sau.
        unchoked_ids = [p for p in peer_ids if self._choking.is_unchoked(p)]
        with self._sock_lock:
            sockets = {
                peer_id: tuple(self._socket_peers.get(peer_id, ()))
                for peer_id in unchoked_ids
            }
        message = create_unchoke_msg()
        for peer_sockets in sockets.values():
            for sock in peer_sockets:
                if self._send(sock, message):
                    with self._sock_lock:
                        self._sent_choking_states[sock] = True

    # ── Số liệu cho giao diện ─────────────────────────────────────────── #

    def _record_upload_stats(self, info_hash: str, peer_id: str, byte_count: int) -> None:
        self.upload_meter.add(byte_count)
        with self._stats_lock:
            meter = self._file_upload_meters.setdefault((info_hash, peer_id), RateMeter())
            total = self._file_upload_total.setdefault(info_hash, RateMeter())
        meter.add(byte_count)
        total.add(byte_count)

    def record_udp_upload(self, info_hash: str, peer_id: str, ip: str, byte_count: int,
                          encrypted: bool) -> None:
        """Ghi nhận mảnh gửi qua UDP để giao diện hiện tốc độ và peer đang tải."""
        with self._stats_lock:
            self._udp_peers[peer_id] = {"ip": ip, "encrypted": encrypted}
        self._record_upload_stats(info_hash, peer_id, byte_count)

    def file_upload_rate(self, info_hash: str) -> float:
        """Tốc độ upload hiện tại (byte/giây) của riêng một file."""
        with self._stats_lock:
            meter = self._file_upload_total.get(info_hash)
        return meter.rate() if meter else 0.0

    def file_uploaded_bytes(self, info_hash: str) -> int:
        with self._stats_lock:
            meter = self._file_upload_total.get(info_hash)
        return meter.total if meter else 0

    def snapshot_uploads(self, info_hash: str) -> List[Dict]:
        """Danh sách peer đang tải file info_hash từ mình, kèm trạng thái Tit-for-Tat."""
        unchoked = self._choking.unchoked_peers()
        optimistic = self._choking.optimistic_peers()
        with self._stats_lock:
            peers = {p: dict(v) for p, v in self._file_peers.get(info_hash, {}).items()}
            meters = {p: self._file_upload_meters.get((info_hash, p)) for p in peers}
            # UDP không có kết nối để theo dõi: coi là đang tải khi vừa nhận mảnh gần đây.
            udp_peers = [(p, self._udp_peers[p], meter)
                         for (file_hash, p), meter in self._file_upload_meters.items()
                         if file_hash == info_hash and p in self._udp_peers and p not in peers]
        result = []
        for p_id, info, meter in udp_peers:
            rate = meter.rate()
            if rate > 0:
                result.append({"peer_id": p_id, **info, "rate": rate, "sent": meter.total,
                               "choke_state": "udp", "path": "DIRECT_UDP"})
        for p_id, info in peers.items():
            meter = meters.get(p_id)
            if p_id in optimistic:
                choke_state = "optimistic"
            elif p_id in unchoked:
                choke_state = "unchoked"
            else:
                choke_state = "choked"
            result.append({
                "peer_id": p_id,
                "ip": info["ip"],
                "rate": meter.rate() if meter else 0.0,
                "sent": meter.total if meter else 0,
                "choke_state": choke_state,
                "path": info.get("path", "DIRECT_TCP"),
                "encrypted": info["encrypted"],
            })
        result.sort(key=lambda p: (-p["rate"], p["peer_id"]))
        return result

    def record_download(self, peer_id: str, byte_count: int) -> None:
        """Ghi nhận số byte nhận được từ Peer để tính điểm Tit-for-Tat."""
        self._choking.record_download(peer_id, byte_count)

    # ── Broadcast HAVE ────────────────────────────────────────────────── #

    def broadcast_have(self, piece_index: int) -> None:
        """Thông báo đến mọi Peer đang kết nối rằng ta vừa có thêm 1 piece mới."""
        have_msg = {
            "type": MessageType.HAVE.value,
            "piece_index": piece_index,
        }
        with self._sock_lock:
            sockets = list(self._active_sockets.values())
        for sock in sockets:
            try:
                self._send(sock, have_msg)
            except Exception:
                pass
