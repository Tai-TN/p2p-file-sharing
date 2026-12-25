"""Truyền mảnh qua đường UDP đã xác nhận bằng probe/ACK.

Giao thức UDP trực tiếp: gói dữ liệu 1200 byte, xác nhận gộp SACK 256-bit,
Adaptive RTO (Jacobson/Karels), Fast Retransmit, AIMD và pacing theo chùm 4 gói.
Cửa sổ gửi tự dò theo đường truyền và được nhớ cho từng peer, người dùng không phải chỉnh.
Mỗi mảnh chỉ được công nhận sau SHA-256 ở PieceManager.

Mã hóa (tài liệu thiết kế, mục 5): mọi gói (REQUEST, DATA, ACK, NAK, SACK) được mã hóa
bằng khóa phiên ``UdpSession`` lấy từ ``HolePunchManager`` theo địa chỉ bên kia.
Gói trên mạng = phần đầu 21 byte (để rõ, làm AAD) + bộ đếm 8 byte + bản mã + thẻ 16 byte.
Gói từ địa chỉ chưa có khóa phiên, gói bị sửa hoặc bị phát lại đều bị bỏ, không trả lời.
Ngoại lệ: hai máy cùng tắt mã hóa thì mảnh đi trong gói ``PLAIN_DATA`` = phần đầu 21 byte + dữ liệu;
các gói điều khiển vẫn mã hóa, nên không ai giả được yêu cầu gửi rõ.
"""

from dataclasses import dataclass
import math
import os
import queue
import struct
import threading
import time
from typing import Callable, Optional, Tuple

from protocol.secure import UDP_OVERHEAD


MAGIC = b"P2PF"
REQUEST, DATA, ACK, NAK, SACK, PLAIN_DATA = 1, 2, 3, 4, 5, 6
PLAIN_OK = 1  # số gói của REQUEST: máy tải cũng tắt mã hóa, nhận được PLAIN_DATA (bản trước luôn gửi 0)
HEADER = struct.Struct("!4sB8sII")
SACK_STRUCT = struct.Struct("!I4Q")
SACK_MASK_BITS = 256
CHUNK_SIZE = 1200
WINDOW = 256
MIN_WINDOW = 16
MAX_WINDOW = 256
PIECE_TIMEOUT = 30.0
MAX_UPLOADS_PER_PEER = 4
MAX_TOTAL_UPLOADS = 16
REQUEST_RETRY_INTERVAL = 0.25
BAD_PACKET_LOG_INTERVAL = 10.0


@dataclass
class _DownloadSession:
    """Trạng thái phiên tải một mảnh đang hoạt động ở phía người nhận."""
    addr: tuple
    piece: int
    inbox: queue.Queue
    plain: bool = False


@dataclass
class _UploadSession:
    """Trạng thái phiên gửi một mảnh đang hoạt động ở phía người gửi."""
    addr: tuple
    piece: int
    acks: queue.Queue


@dataclass
class _CompletedDownload:
    """Bản ghi mảnh đã hoàn tất để trả SACK lặp nếu người gửi lỡ mất xác nhận cuối."""
    addr: tuple
    piece: int
    expires_at: float
    chunks: int


def _pack_sack(cum_ack: int, received: set[int]) -> bytes:
    """Mã hóa cumulative ACK và bitmask SACK 256-bit cho các gói sau ``cum_ack``.

    Args:
        cum_ack: Chỉ số gói nhỏ nhất chưa nhận được (mọi gói ``< cum_ack`` đã đủ).
        received: Tập các chỉ số gói đã nhận hợp lệ.

    Returns:
        Chuỗi 36 byte theo định dạng ``!I4Q`` (bit ``k`` ứng với ``cum_ack + 1 + k``).
    """
    words = [0, 0, 0, 0]
    for seq in received:
        offset = seq - cum_ack - 1
        if 0 <= offset < SACK_MASK_BITS:
            # Dùng dịch bit để ánh xạ vị trí k (0..255) vào đúng word uint64 và bit lẻ.
            words[offset >> 6] |= 1 << (offset & 63)
    return SACK_STRUCT.pack(cum_ack, *words)


def _unpack_sack(payload: bytes) -> Optional[Tuple[int, Tuple[int, int, int, int]]]:
    """Giải mã payload SACK 256-bit nhận từ mạng.

    Args:
        payload: Payload thô đứng sau header UDP.

    Returns:
        Cặp ``(cum_ack, (w0, w1, w2, w3))`` nếu độ dài hợp lệ, ngược lại ``None``.
    """
    if len(payload) != SACK_STRUCT.size:
        return None
    cum_ack, w0, w1, w2, w3 = SACK_STRUCT.unpack(payload)
    return cum_ack, (w0, w1, w2, w3)


class UDPTransfer:
    """Điều phối truyền/nhận mảnh file trực tiếp trên socket UDP dùng chung."""

    def __init__(self, manager, piece_provider: Callable[[str], object],
                 window: int = WINDOW, encrypt: bool = True):
        """Khởi tạo bộ truyền UDP.

        Args:
            manager: ``HolePunchManager`` cung cấp socket UDP và endpoint đã xác thực.
            piece_provider: Hàm tra cứu ``PieceManager`` theo ``info_hash``.
            window: Trần cửa sổ gửi cho mỗi mảnh (``MIN_WINDOW..MAX_WINDOW``); mức thực tế tự dò.
            encrypt: False để gửi và nhận mảnh không mã hóa với peer cũng tắt mã hóa.

        Returns:
            None.
        """
        if not isinstance(window, int) or not MIN_WINDOW <= window <= MAX_WINDOW:
            raise ValueError(f"udp_window phải trong khoảng {MIN_WINDOW}–{MAX_WINDOW}")
        self.manager = manager
        self.piece_provider = piece_provider
        self.window = window
        self.encrypt = encrypt
        self._downloads: dict[bytes, _DownloadSession] = {}
        self._uploads: dict[bytes, _UploadSession] = {}
        self._upload_threads: set[threading.Thread] = set()
        self._completed: dict[bytes, _CompletedDownload] = {}
        # addr -> (cwnd, ssthresh, srtt, rttvar, rto) của mảnh gửi trọn gần nhất, để mảnh sau khỏi dò lại.
        self._path_state: dict[tuple, tuple[float, float, float, float, float]] = {}
        self._bad_packet_log: dict[tuple, float] = {}  # địa chỉ -> lần ghi log gần nhất
        self.plain_peers: set[str] = set()  # peer gửi cho máy này mảnh gần nhất không mã hóa
        self._lock = threading.Lock()
        self._closed = threading.Event()
        self.on_upload_stats = None
        manager.on_data_packet = self.handle_packet

    def close(self) -> None:
        """Đóng bộ truyền và chờ các luồng gửi đang chạy kết thúc gọn.

        Args:
            Không có.

        Returns:
            None.
        """
        self._closed.set()
        self.manager.on_data_packet = None
        with self._lock:
            self._completed.clear()
            threads = list(self._upload_threads)
        for thread in threads:
            if thread is not threading.current_thread():
                thread.join(timeout=1.0)

    def _send(self, kind: int, nonce: bytes, piece: int, seq: int,
              payload: bytes, addr: tuple) -> bool:
        """Đóng gói header và gửi một datagram UDP tới ``addr``.

        Args:
            kind: Loại gói tin (``REQUEST``, ``DATA``, ``PLAIN_DATA``, ``ACK``, ``NAK``, ``SACK``).
            nonce: Mã phiên 8 byte để ghép đúng luồng tải/gửi mảnh.
            piece: Chỉ số mảnh.
            seq: Số thứ tự gói trong mảnh (hoặc ``last_seq`` với ``SACK``).
            payload: Dữ liệu đi kèm sau header.
            addr: Địa chỉ ``(ip, port)`` đích.

        Returns:
            ``True`` nếu gửi thành công, ``False`` nếu socket đóng, chưa có khóa phiên
            với ``addr`` hoặc lỗi OS.
        """
        sock = self.manager._shared_socket
        session = self.manager.get_session(addr)
        if sock is None or session is None or self._closed.is_set():
            return False
        header = HEADER.pack(MAGIC, kind, nonce, piece, seq)
        try:
            sock.sendto(header + (payload if kind == PLAIN_DATA else session.seal(header, payload)), addr)
            return True
        except (OSError, ValueError):
            return False

    def _log_bad_packet(self, addr: tuple, reason: str) -> None:
        """Ghi log gói bị bỏ, tối đa một dòng mỗi 10 giây cho mỗi địa chỉ."""
        now = time.monotonic()
        with self._lock:
            if now - self._bad_packet_log.get(addr, -BAD_PACKET_LOG_INTERVAL) < BAD_PACKET_LOG_INTERVAL:
                return
            if len(self._bad_packet_log) >= 256:
                self._bad_packet_log.clear()
            self._bad_packet_log[addr] = now
        print(f"[UDP] Bỏ gói từ {addr[0]}:{addr[1]}: {reason}")

    def request_piece(self, peer_id: str, info_hash: str, piece_index: int,
                      expected_length: int, timeout: float = PIECE_TIMEOUT,
                      cancel_event: Optional[threading.Event] = None) -> Optional[bytes]:
        """Tải trọn vẹn một mảnh từ peer qua UDP sử dụng xác nhận gộp SACK 256-bit.

        Args:
            peer_id: Định danh peer nguồn đã đục lỗ thành công.
            info_hash: Mã hex 64 ký tự SHA-256 của file.
            piece_index: Chỉ số mảnh cần tải.
            expected_length: Độ dài chính xác (byte) của mảnh.
            timeout: Thời gian chờ tối đa (giây).
            cancel_event: Cờ hủy từ tầng điều phối nếu có.

        Returns:
            Nội dung byte của mảnh khi nhận đủ, hoặc ``None`` nếu lỗi/hủy/timeout.
        """
        addr = self.manager.get_endpoint(peer_id)
        if (addr is None or not isinstance(piece_index, int) or piece_index < 0
                or not 0 < expected_length <= 4 * 1024 * 1024):
            return None
        try:
            file_id = bytes.fromhex(info_hash)
        except ValueError:
            return None
        if len(file_id) != 32:
            return None

        nonce = os.urandom(8)
        if self._closed.is_set() or (cancel_event and cancel_event.is_set()):
            return None
        inbox = queue.Queue(maxsize=MAX_WINDOW * 4)
        with self._lock:
            self._downloads[nonce] = download = _DownloadSession(addr=addr, piece=piece_index, inbox=inbox)
        chunks = math.ceil(expected_length / CHUNK_SIZE)
        buffer = bytearray(expected_length)
        received: set[int] = set()
        cum_ack = 0
        new_since_sack = 0
        ooo_since_hole = 0
        last_fast_sack_cum = -1
        dup_pending = False
        last_seq = 0
        last_sack_at = time.monotonic()
        deadline = last_sack_at + timeout
        next_request = 0.0
        try:
            while (not self._closed.is_set()
                   and not (cancel_event and cancel_event.is_set())
                   and time.monotonic() < deadline):
                now = time.monotonic()
                if not received and now >= next_request:
                    self._send(REQUEST, nonce, piece_index, 0 if self.encrypt else PLAIN_OK, file_id, addr)
                    next_request = now + REQUEST_RETRY_INTERVAL
                try:
                    kind, seq, payload = inbox.get(timeout=0.015)
                except queue.Empty:
                    # Sau 15 ms không có gói mới mà còn dữ liệu chưa xác nhận thì gửi SACK.
                    if new_since_sack > 0 or dup_pending:
                        self._send(SACK, nonce, piece_index, last_seq,
                                   _pack_sack(cum_ack, received), addr)
                        new_since_sack = 0
                        dup_pending = False
                        last_sack_at = time.monotonic()
                    continue
                if kind == NAK:
                    return None
                if kind != DATA or seq >= chunks:
                    continue
                offset = seq * CHUNK_SIZE
                size = min(CHUNK_SIZE, expected_length - offset)
                if len(payload) != size:
                    continue
                now = time.monotonic()
                send_sack = False
                last_seq = seq
                if seq not in received:
                    buffer[offset:offset + size] = payload
                    received.add(seq)
                    new_since_sack += 1
                    prev_cum = cum_ack
                    while cum_ack in received:
                        cum_ack += 1
                    if cum_ack == chunks:
                        # Gửi 2 gói SACK hoàn tất để giảm nguy cơ mất xác nhận cuối.
                        final_sack = _pack_sack(cum_ack, set())
                        self._send(SACK, nonce, piece_index, last_seq, final_sack, addr)
                        self._send(SACK, nonce, piece_index, last_seq, final_sack, addr)
                        with self._lock:
                            if len(self._completed) >= 128:
                                self._completed.pop(next(iter(self._completed)))
                            self._completed[nonce] = _CompletedDownload(
                                addr=addr,
                                piece=piece_index,
                                expires_at=now + PIECE_TIMEOUT,
                                chunks=chunks,
                            )
                            (self.plain_peers.add if download.plain else self.plain_peers.discard)(peer_id)
                        return bytes(buffer)
                    if cum_ack > prev_cum:
                        ooo_since_hole = 0
                        if prev_cum == last_fast_sack_cum:
                            # Lỗ cũ vừa được lấp; báo ngay cum_ack mới để giải phóng cửa sổ.
                            send_sack = True
                    elif seq > cum_ack and cum_ack != last_fast_sack_cum:
                        # Giới hạn SACK vượt thứ tự: báo sớm 1 lần khi đủ 3 gói sau lỗ.
                        ooo_since_hole += 1
                        if ooo_since_hole >= 3:
                            last_fast_sack_cum = cum_ack
                            ooo_since_hole = 0
                            send_sack = True
                    if new_since_sack >= 8 or (now - last_sack_at) >= 0.015:
                        send_sack = True
                else:
                    # Gói lặp thường do mất SACK trước đó; phản hồi có tiết chế.
                    dup_pending = True
                    if ((now - last_sack_at) >= 0.015
                            or (seq < cum_ack and (now - last_sack_at) >= 0.005)):
                        send_sack = True
                if send_sack:
                    self._send(SACK, nonce, piece_index, last_seq,
                               _pack_sack(cum_ack, received), addr)
                    new_since_sack = 0
                    dup_pending = False
                    last_sack_at = now
            return None
        finally:
            with self._lock:
                self._downloads.pop(nonce, None)

    def handle_packet(self, data: bytes, addr: tuple) -> None:
        """Phân loại gói tin UDP đến và đẩy vào đúng hàng đợi tải/gửi mảnh.

        Args:
            data: Dữ liệu datagram thô nhận từ socket UDP.
            addr: Địa chỉ ``(ip, port)`` của peer gửi gói.

        Returns:
            None.
        """
        if len(data) < HEADER.size:
            return
        magic, kind, nonce, piece, seq = HEADER.unpack_from(data)
        plain = kind == PLAIN_DATA
        overhead = 0 if plain else UDP_OVERHEAD
        if (magic != MAGIC or self._closed.is_set()
                or not overhead <= len(data) - HEADER.size <= overhead + CHUNK_SIZE):
            return
        session = self.manager.get_session(addr)
        if session is None:
            return  # chưa đục lỗ thành công với địa chỉ này: không có khóa
        if plain:
            if self.encrypt:
                self._log_bad_packet(addr, "dữ liệu không mã hóa, trong khi máy này bật mã hóa")
                return
            kind, payload = DATA, data[HEADER.size:]
        else:
            try:
                payload = session.open(data[:HEADER.size], data[HEADER.size:])
            except ValueError as exc:
                self._log_bad_packet(addr, str(exc))
                return
        if kind == REQUEST:
            self._handle_request(nonce, piece, payload, addr, seq == PLAIN_OK and not self.encrypt)
            return
        with self._lock:
            download = self._downloads.get(nonce)
            upload = self._uploads.get(nonce)
            completed = self._completed.get(nonce)
            if completed and completed.expires_at < time.monotonic():
                self._completed.pop(nonce, None)
                completed = None
        if kind in (DATA, NAK) and download and addr == download.addr and piece == download.piece:
            download.plain = plain
            try:
                download.inbox.put_nowait((kind, seq, payload))
            except queue.Full:
                pass  # sender sẽ gửi lại gói chưa có xác nhận
        elif kind == ACK and not payload and upload and addr == upload.addr and piece == upload.piece:
            try:
                upload.acks.put_nowait((ACK, seq, None))
            except queue.Full:
                pass
        elif kind == SACK and upload and addr == upload.addr and piece == upload.piece:
            parsed = _unpack_sack(payload)
            if parsed is not None:
                try:
                    upload.acks.put_nowait((SACK, seq, parsed))
                except queue.Full:
                    pass
        elif kind == DATA and completed and addr == completed.addr and piece == completed.piece:
            self._send(SACK, nonce, piece, seq, _pack_sack(completed.chunks, set()), addr)
        elif kind == DATA and not download and self.manager.has_endpoint(addr):
            # Phiên đã bỏ (tạm dừng, hết giờ): báo bên gửi dừng, nếu không nó giữ chỗ tới 30 giây.
            self._send(NAK, nonce, piece, seq, b"", addr)
        elif kind == NAK and upload and addr == upload.addr and piece == upload.piece:
            try:
                upload.acks.put_nowait((NAK, seq, None))
            except queue.Full:
                pass  # gói DATA kế tiếp sẽ lại nhận NAK

    def _handle_request(self, nonce: bytes, piece: int, payload: bytes,
                        addr: tuple, plain: bool = False) -> None:
        """Kiểm tra yêu cầu tải mảnh và khởi tạo luồng gửi trong giới hạn per-peer/tổng.

        Args:
            nonce: Mã phiên 8 byte do bên nhận tạo.
            piece: Chỉ số mảnh được yêu cầu.
            payload: 32 byte ``info_hash`` dạng nhị phân.
            addr: Địa chỉ ``(ip, port)`` của peer yêu cầu.
            plain: Hai máy cùng tắt mã hóa nên gửi mảnh không mã hóa.

        Returns:
            None.
        """
        if len(payload) != 32 or self.manager.get_session(addr) is None:
            return
        pm = self.piece_provider(payload.hex())
        if pm is None or not isinstance(piece, int) or piece >= pm.num_pieces:
            self._send(NAK, nonce, piece, 0, b"", addr)
            return
        if not pm.has_piece(piece):
            self._send(NAK, nonce, piece, 0, b"", addr)
            return
        acks = queue.Queue(maxsize=MAX_WINDOW * 4)
        with self._lock:
            if (self._closed.is_set()
                    or nonce in self._uploads
                    or len(self._uploads) >= MAX_TOTAL_UPLOADS):
                return
            per_peer = sum(1 for session in self._uploads.values() if session.addr == addr)
            if per_peer >= MAX_UPLOADS_PER_PEER:
                return
            self._uploads[nonce] = _UploadSession(addr=addr, piece=piece, acks=acks)
            thread = threading.Thread(target=self._send_piece,
                                      args=(nonce, piece, pm, addr, acks, payload.hex(), plain),
                                      daemon=True)
            self._upload_threads.add(thread)
            thread.start()

    def _send_piece(self, nonce: bytes, piece: int, pm,
                    addr: tuple, acks: queue.Queue, info_hash: str = "", plain: bool = False) -> None:
        """Gửi toàn bộ các gói của một mảnh với SACK, Adaptive RTO, Fast Retransmit, AIMD và pacing.

        Args:
            nonce: Mã phiên 8 byte của phiên upload.
            piece: Chỉ số mảnh cần gửi.
            pm: ``PieceManager`` đọc dữ liệu mảnh từ đĩa.
            addr: Địa chỉ ``(ip, port)`` của peer nhận.
            acks: Hàng đợi nhận ``ACK`` đơn lẻ và ``SACK`` 256-bit.
            info_hash: File chứa mảnh, chỉ dùng cho số liệu upload.
            plain: Gửi mảnh không mã hóa.

        Returns:
            None.
        """
        data_kind = PLAIN_DATA if plain else DATA
        total_packets = 0
        confirmed: set[int] = set()
        retransmitted: set[int] = set()
        retransmissions = 0
        rtt_samples: list[float] = []
        srtt: Optional[float] = None
        rttvar = 0.0
        rto = 0.35
        cwnd = float(min(16, self.window))
        ssthresh = float(self.window)
        last_loss_at = -1e9
        round_started = -1e9
        round_losses = 0
        backed_off_at = -1e9
        old_rto = 0.0
        with self._lock:
            if addr in self._path_state:
                cwnd, ssthresh, srtt, rttvar, rto = self._path_state[addr]

        # perf_counter thay cho monotonic: trên Windows monotonic chỉ nhảy theo bước ~15,6 ms
        # nên RTT trong LAN/localhost luôn đo ra 0.
        def _record_rtt(sent_at: float, now_ts: float) -> None:
            # Ước lượng RTO theo Jacobson/Karels, giới hạn trong [0.08s, 1.5s]. Cộng 30 ms vì bên nhận
            # gom SACK 15 ms, timer thô của Windows còn làm trễ thêm chừng đó.
            nonlocal srtt, rttvar, rto
            sample = max(0.0, now_ts - sent_at)
            rtt_samples.append(sample * 1000.0)
            if srtt is None:
                srtt = sample
                rttvar = sample / 2.0
            else:
                rttvar = 0.75 * rttvar + 0.25 * abs(srtt - sample)
                srtt = 0.875 * srtt + 0.125 * sample
            rto = min(1.5, max(0.08, srtt + 4.0 * rttvar + 0.03))

        def _on_loss(sent_at: float, now_ts: float) -> None:
            # Gọi một lần cho mỗi gói, ở lần mất đầu tiên. Mất lẻ tẻ là nhiễu: chỉ khi một vòng RTT mất quá
            # 2% cửa sổ mới coi là nghẽn và giảm cwnd × 0.7 (tối thiểu 8). Gói gửi trước lần giảm gần nhất
            # thuộc cùng sự cố đó nên bỏ qua, nhờ vậy mỗi RTT chỉ giảm tối đa 1 lần.
            nonlocal cwnd, ssthresh, last_loss_at, round_started, round_losses
            if sent_at <= last_loss_at:
                return
            if now_ts - round_started >= (srtt or 0.05):
                round_started, round_losses = now_ts, 0
            round_losses += 1
            if round_losses > max(1.0, cwnd * 0.02):
                ssthresh = max(8.0, cwnd * 0.7)
                cwnd = ssthresh
                last_loss_at = now_ts

        try:
            data = pm.read_piece(piece)
            if data is None or not 0 < len(data) <= 4 * 1024 * 1024:
                self._send(NAK, nonce, piece, 0, b"", addr)
                return
            chunks = [data[i:i + CHUNK_SIZE] for i in range(0, len(data), CHUNK_SIZE)]
            total_packets = len(chunks)
            pending: dict[int, float] = {}
            next_seq = 0
            overslept = 0.0
            # perf_counter: time.monotonic() của Windows trước Python 3.13 nhảy từng bước 15,6 ms, quá thô.
            deadline = time.perf_counter() + PIECE_TIMEOUT
            while (not self._closed.is_set() and len(confirmed) < total_packets
                   and time.perf_counter() < deadline):
                sent_in_burst = 0
                while (next_seq < total_packets
                       and len(pending) < int(cwnd)
                       and sent_in_burst < 4):
                    if not self._send(data_kind, nonce, piece, next_seq, chunks[next_seq], addr):
                        return
                    pending[next_seq] = time.perf_counter()
                    next_seq += 1
                    sent_in_burst += 1
                if sent_in_burst > 0 and len(pending) >= 4 and acks.empty():
                    # Pacing nhẹ theo đúng số gói vừa gửi để tránh dồn burst làm tràn bộ đệm NAT.
                    pace = min(0.005, max(0.0005, (srtt or 0.02) / max(cwnd, 8.0) * sent_in_burst))
                    # Hệ điều hành có thể đánh thức muộn (Windows đời cũ tới 15,6 ms): ngủ lố bao nhiêu thì
                    # trừ vào các lần nghỉ sau bấy nhiêu.
                    pause = pace - overslept
                    slept_from = time.perf_counter()
                    time.sleep(max(0.0, pause))
                    overslept = min(0.03, time.perf_counter() - slept_from - pause)

                # Rút toàn bộ hàng đợi ACK/SACK mỗi vòng; chỉ chặn tối đa 15ms khi hết hạn ngạch gửi.
                items = []
                can_send = next_seq < total_packets and len(pending) < int(cwnd)
                if not can_send:
                    try:
                        items.append(acks.get(timeout=0.015))
                    except queue.Empty:
                        pass
                while True:
                    try:
                        items.append(acks.get_nowait())
                    except queue.Empty:
                        break

                now = time.perf_counter()
                for kind, ack_seq, sack_data in items:
                    if kind == NAK:
                        return
                    newly_acked = 0
                    if kind == ACK:
                        if ack_seq in pending:
                            sent_at = pending.pop(ack_seq)
                            confirmed.add(ack_seq)
                            newly_acked = 1
                            if ack_seq not in retransmitted:
                                _record_rtt(sent_at, now)
                    elif kind == SACK and sack_data is not None:
                        cum_ack, words = sack_data
                        if cum_ack > total_packets:
                            # Bỏ qua SACK sai biên từ mạng không đáng tin cậy.
                            continue
                        newly_confirmed: dict[int, float] = {}
                        for pseq in list(pending.keys()):
                            if pseq < cum_ack:
                                newly_confirmed[pseq] = pending.pop(pseq)
                            else:
                                offset = pseq - cum_ack - 1
                                if (0 <= offset < SACK_MASK_BITS
                                        and (words[offset >> 6] >> (offset & 63)) & 1):
                                    newly_confirmed[pseq] = pending.pop(pseq)
                        if newly_confirmed:
                            confirmed.update(newly_confirmed)
                            newly_acked = len(newly_confirmed)
                            # Ưu tiên lấy mẫu RTT từ đúng gói kích hoạt SACK (tránh nhiễu delayed ACK).
                            sample_seq = None
                            if ack_seq in newly_confirmed and ack_seq not in retransmitted:
                                sample_seq = ack_seq
                            elif not rtt_samples:
                                for pseq in newly_confirmed:
                                    if pseq not in retransmitted:
                                        sample_seq = pseq
                                        break
                            if sample_seq is not None:
                                _record_rtt(newly_confirmed[sample_seq], now)

                    if newly_acked > 0 and next_seq < total_packets:
                        # AIMD: tăng nhanh tới ssthresh rồi tăng tuyến tính 1 gói/RTT. Hết gói để gửi thì
                        # cửa sổ không còn bị dùng hết, tăng tiếp là tăng khống.
                        cwnd += newly_acked if cwnd < ssthresh else newly_acked / max(cwnd, 1.0)
                        # RTT tới 0,5 giây là đường gửi chậm đang dồn hàng đợi dài: cửa sổ quá 64 gói không
                        # nhanh hơn, chỉ trễ thêm và làm gói bị tưởng là mất.
                        cwnd = min(cwnd, float(self.window if (srtt or 0.0) < 0.5 else min(64, self.window)))

                if items or not can_send:
                    # Fast Retransmit: SACK vừa về cho thấy gói gửi sau nó từ 3 bậc đã tới nơi thì coi là mất.
                    # Gửi lại rồi mà SACK vẫn báo thiếu thì chờ ít nhất 1 RTT mới gửi nữa.
                    newest = max(confirmed, default=-1) if items else -1
                    rtx_cooldown = max(0.05, srtt or 0.05)
                    lost = {pseq for pseq, sent_at in pending.items() if pseq <= newest - 3
                            and (pseq not in retransmitted or now - sent_at >= rtx_cooldown)}
                    # Gói nằm xa hơn tầm báo của SACK (256 gói sau chỗ thiếu đầu tiên) có thể đã tới nơi mà bên
                    # nhận chưa báo được, nên chưa tính là quá hạn.
                    reach = min(pending, default=0) + SACK_MASK_BITS
                    # Gói gửi trước lần giãn RTO gần nhất vẫn theo hạn cũ, không phải chờ gấp đôi.
                    expired = {pseq for pseq, sent_at in pending.items()
                               if now - sent_at >= (rto if sent_at >= backed_off_at else old_rto)
                               and pseq <= reach}
                    if expired and now - backed_off_at >= rto:
                        # Quá hạn nghĩa là mạng đang ngắt, hoặc RTT vừa vọt quá RTO. Gói đã gửi lại không cho
                        # mẫu RTT, nên phải giãn RTO gấp đôi tới khi có gói về kịp để đo lại. Các gói cùng
                        # quá hạn một đợt chỉ tính một lần.
                        backed_off_at, old_rto = now, rto
                        rto = min(1.5, rto * 2.0)
                    for pseq in sorted(lost | expired):
                        if not self._send(data_kind, nonce, piece, pseq, chunks[pseq], addr):
                            return
                        if pseq not in retransmitted:
                            _on_loss(pending[pseq], now)
                        retransmissions += 1
                        retransmitted.add(pseq)
                        pending[pseq] = now
        finally:
            if total_packets:
                stats = {"piece": piece, "peer": f"{addr[0]}:{addr[1]}",
                         "info_hash": info_hash, "addr": addr, "encrypted": not plain,
                         # Chỉ tính là đã gửi khi bên nhận xác nhận đủ mảnh, giống đường TCP.
                         "bytes": len(data) if len(confirmed) == total_packets else 0,
                         "acked": len(confirmed), "packets": total_packets,
                         "retransmissions": retransmissions,
                         "rtt_samples": len(rtt_samples),
                         "rtt_avg_ms": sum(rtt_samples) / len(rtt_samples) if rtt_samples else None,
                         "rtt_max_ms": max(rtt_samples) if rtt_samples else None}
                avg = f"{stats['rtt_avg_ms']:.1f}" if rtt_samples else "n/a"
                peak = f"{stats['rtt_max_ms']:.1f}" if rtt_samples else "n/a"
                print(f"[UDP upload] peer={stats['peer']} piece={piece} "
                      f"ACK={len(confirmed)}/{total_packets} gửi_lại={retransmissions} "
                      f"cửa_sổ={int(cwnd)} "
                      f"RTT_mẫu={len(rtt_samples)} RTT_TB={avg}ms RTT_cao={peak}ms")
                if self.on_upload_stats is not None:
                    try:
                        self.on_upload_stats(stats)
                    except Exception:
                        pass
            with self._lock:
                self._path_state.pop(addr, None)
                if len(confirmed) == total_packets and srtt is not None:
                    if len(self._path_state) >= 128:
                        self._path_state.pop(next(iter(self._path_state)))
                    self._path_state[addr] = (cwnd, ssthresh, srtt, rttvar, rto)
                self._uploads.pop(nonce, None)
                self._upload_threads.discard(threading.current_thread())
