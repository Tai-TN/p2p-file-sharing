"""Truyền mảnh qua đường UDP đã xác nhận bằng probe/ACK.

Giao thức demo: một yêu cầu cho mỗi mảnh, gói dữ liệu 1024 byte, cửa sổ có giới hạn
gói và ACK riêng từng gói. Mỗi mảnh chỉ được công nhận sau SHA-256 ở PieceManager.

Mã hóa (tài liệu thiết kế, mục 5.4–5.6): mọi gói REQUEST, DATA, ACK, NAK được mã hóa bằng
khóa phiên UdpSession lấy từ HolePunchManager theo địa chỉ bên kia. Phần đầu 21 byte để rõ
và làm AAD; nội dung đi kèm thẻ xác thực 16 byte. Gói từ địa chỉ chưa có khóa phiên, hoặc
giải mã thất bại, bị bỏ mà không trả lời.
"""

import math
import os
import queue
import struct
import threading
import time
from collections import OrderedDict
from typing import Callable, Optional

from protocol.secure import TAG_SIZE


MAGIC = b"P2PF"
REQUEST, DATA, ACK, NAK = 1, 2, 3, 4
HEADER = struct.Struct("!4sB8sII")
CHUNK_SIZE = 1024
WINDOW = 48
MIN_WINDOW = 16
MAX_WINDOW = 128
PIECE_TIMEOUT = 30.0
SERVED_NONCE_LIMIT = 4096     # số REQUEST đã phục vụ được nhớ để chống phát lại
SERVED_NONCE_TTL = 600.0      # giây
BAD_PACKET_LOG_INTERVAL = 10.0


class UDPTransfer:
    def __init__(self, manager, piece_provider: Callable[[str], object],
                 window: int = WINDOW):
        if not isinstance(window, int) or not MIN_WINDOW <= window <= MAX_WINDOW:
            raise ValueError(f"udp_window phải trong khoảng {MIN_WINDOW}–{MAX_WINDOW}")
        self.manager = manager
        self.piece_provider = piece_provider
        self.window = window
        self._downloads = {}
        self._uploads = {}
        self._upload_threads = set()
        self._completed = {}
        self._served = OrderedDict()   # (địa chỉ, nonce) -> hết hạn; chống phát lại REQUEST
        self._bad_packet_log = {}      # địa chỉ -> lần ghi log gần nhất
        self._lock = threading.Lock()
        self._closed = threading.Event()
        self.on_upload_stats = None
        manager.on_data_packet = self.handle_packet

    def close(self) -> None:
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
        sock = self.manager._shared_socket
        session = self.manager.get_session(addr)
        if sock is None or session is None or self._closed.is_set():
            return False
        header = HEADER.pack(MAGIC, kind, nonce, piece, seq)
        try:
            sock.sendto(header + session.seal(header, payload), addr)
            return True
        except (OSError, ValueError):
            return False

    def _log_bad_packet(self, addr: tuple, reason: str) -> None:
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
            self._downloads[nonce] = (addr, piece_index, inbox)
        chunks = math.ceil(expected_length / CHUNK_SIZE)
        buffer = bytearray(expected_length)
        received = set()
        deadline = time.monotonic() + timeout
        next_request = 0.0
        try:
            while (not self._closed.is_set()
                   and not (cancel_event and cancel_event.is_set())
                   and time.monotonic() < deadline):
                now = time.monotonic()
                if not received and now >= next_request:
                    self._send(REQUEST, nonce, piece_index, 0, file_id, addr)
                    next_request = now + 1.0
                try:
                    kind, seq, payload = inbox.get(timeout=0.2)
                except queue.Empty:
                    continue
                if kind == NAK:
                    return None
                if kind != DATA or seq >= chunks:
                    continue
                offset = seq * CHUNK_SIZE
                size = min(CHUNK_SIZE, expected_length - offset)
                if len(payload) != size:
                    continue
                if seq not in received:
                    buffer[offset:offset + size] = payload
                    received.add(seq)
                self._send(ACK, nonce, piece_index, seq, b"", addr)
                if len(received) == chunks:
                    with self._lock:
                        if len(self._completed) >= 128:
                            self._completed.pop(next(iter(self._completed)))
                        self._completed[nonce] = (addr, piece_index,
                                                   time.monotonic() + PIECE_TIMEOUT)
                    return bytes(buffer)
            return None
        finally:
            with self._lock:
                self._downloads.pop(nonce, None)

    def handle_packet(self, data: bytes, addr: tuple) -> None:
        if not HEADER.size + TAG_SIZE <= len(data) <= HEADER.size + CHUNK_SIZE + TAG_SIZE:
            return
        magic, kind, nonce, piece, seq = HEADER.unpack_from(data)
        if magic != MAGIC or self._closed.is_set():
            return
        session = self.manager.get_session(addr)
        if session is None:
            return  # chưa đục lỗ thành công với địa chỉ này: không có khóa
        try:
            payload = session.open(data[:HEADER.size], data[HEADER.size:])
        except ValueError as exc:
            self._log_bad_packet(addr, str(exc))
            return
        if kind == REQUEST:
            self._handle_request(nonce, piece, payload, addr)
            return
        with self._lock:
            download = self._downloads.get(nonce)
            upload = self._uploads.get(nonce)
            completed = self._completed.get(nonce)
            if completed and completed[2] < time.monotonic():
                self._completed.pop(nonce, None)
                completed = None
        if kind in (DATA, NAK) and download and addr == download[0] and piece == download[1]:
            try:
                download[2].put_nowait((kind, seq, payload))
            except queue.Full:
                pass  # sender sẽ gửi lại gói chưa có ACK
        elif kind == ACK and not payload and upload and addr == upload[0] and piece == upload[1]:
            try:
                upload[2].put_nowait(seq)
            except queue.Full:
                pass
        elif kind == DATA and completed and addr == completed[0] and piece == completed[1]:
            self._send(ACK, nonce, piece, seq, b"", addr)

    def _handle_request(self, nonce: bytes, piece: int, payload: bytes,
                        addr: tuple) -> None:
        if len(payload) != 32 or self.manager.get_session(addr) is None:
            return
        now = time.monotonic()
        with self._lock:
            while self._served and next(iter(self._served.values())) < now:
                self._served.popitem(last=False)
            if (addr, nonce) in self._served:
                return  # REQUEST phát lại: yêu cầu này đã được phục vụ
        pm = self.piece_provider(payload.hex())
        if pm is None or not isinstance(piece, int) or piece >= pm.num_pieces:
            self._send(NAK, nonce, piece, 0, b"", addr)
            return
        if not pm.has_piece(piece):
            self._send(NAK, nonce, piece, 0, b"", addr)
            return
        acks = queue.Queue(maxsize=MAX_WINDOW * 4)
        with self._lock:
            if self._closed.is_set() or nonce in self._uploads or len(self._uploads) >= 4:
                return
            self._served[(addr, nonce)] = now + SERVED_NONCE_TTL
            while len(self._served) > SERVED_NONCE_LIMIT:
                self._served.popitem(last=False)
            self._uploads[nonce] = (addr, piece, acks)
            thread = threading.Thread(target=self._send_piece,
                                      args=(nonce, piece, pm, addr, acks), daemon=True)
            self._upload_threads.add(thread)
            thread.start()

    def _send_piece(self, nonce: bytes, piece: int, pm,
                    addr: tuple, acks: queue.Queue) -> None:
        total_packets = 0
        confirmed = set()
        retransmitted = set()
        retransmissions = 0
        rtt_samples = []
        # perf_counter: time.monotonic() trên Windows chỉ nhảy theo bước ~15,6 ms nên đo
        # RTT trong mạng LAN/localhost luôn ra 0.
        try:
            data = pm.read_piece(piece)
            if data is None or not 0 < len(data) <= 4 * 1024 * 1024:
                self._send(NAK, nonce, piece, 0, b"", addr)
                return
            chunks = [data[i:i + CHUNK_SIZE] for i in range(0, len(data), CHUNK_SIZE)]
            total_packets = len(chunks)
            pending = {}
            next_seq = 0
            deadline = time.perf_counter() + PIECE_TIMEOUT
            while (not self._closed.is_set() and len(confirmed) < len(chunks)
                   and time.perf_counter() < deadline):
                while next_seq < len(chunks) and len(pending) < self.window:
                    if not self._send(DATA, nonce, piece, next_seq, chunks[next_seq], addr):
                        return
                    pending[next_seq] = time.perf_counter()
                    next_seq += 1
                try:
                    seq = acks.get(timeout=0.04)
                    if seq in pending:
                        sent_at = pending.pop(seq)
                        confirmed.add(seq)
                        if seq not in retransmitted:
                            rtt_samples.append((time.perf_counter() - sent_at) * 1000)
                except queue.Empty:
                    pass
                now = time.perf_counter()
                for seq, sent_at in list(pending.items()):
                    if now - sent_at >= 0.5:
                        if self._send(DATA, nonce, piece, seq, chunks[seq], addr):
                            retransmissions += 1
                            retransmitted.add(seq)
                            pending[seq] = time.perf_counter()
        finally:
            if total_packets:
                stats = {"piece": piece, "peer": f"{addr[0]}:{addr[1]}",
                         "acked": len(confirmed), "packets": total_packets,
                         "retransmissions": retransmissions,
                         "rtt_samples": len(rtt_samples),
                         "rtt_avg_ms": sum(rtt_samples) / len(rtt_samples) if rtt_samples else None,
                         "rtt_max_ms": max(rtt_samples) if rtt_samples else None}
                avg = f"{stats['rtt_avg_ms']:.1f}" if rtt_samples else "n/a"
                peak = f"{stats['rtt_max_ms']:.1f}" if rtt_samples else "n/a"
                print(f"[UDP upload] peer={stats['peer']} piece={piece} "
                      f"ACK={len(confirmed)}/{total_packets} gửi_lại={retransmissions} "
                      f"RTT_mẫu={len(rtt_samples)} RTT_TB={avg}ms RTT_cao={peak}ms")
                if self.on_upload_stats is not None:
                    try:
                        self.on_upload_stats(stats)
                    except Exception:
                        pass
            with self._lock:
                self._uploads.pop(nonce, None)
                self._upload_threads.discard(threading.current_thread())
