import hashlib
import heapq
import itertools
import json
import math
import os
import queue
import tempfile
import threading
import time
import unittest
import socket
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import patch

from nat.udp_transfer import (
    UDPTransfer, HEADER, MAGIC, REQUEST, DATA, ACK, SACK, CHUNK_SIZE, WINDOW, MAX_WINDOW,
    _pack_sack, _unpack_sack,
)
from nat.stun_client import NATInfo, NATType, STUNClient
from nat.hole_punch import HolePunchManager, UDPHolePuncher, ACK_PREFIX, build_punch_packet
from protocol.secure import UdpSession, new_keypair
from peer.client import P2PClient
from peer.transfer_engine import TransferEngine
from storage.metainfo import create_metainfo, save_metainfo
from storage.piece_manager import PieceManager
from tracker.tracker_server import TrackerServer


class FakeSocket:
    def __init__(self, address):
        self.address = address
        self.remote = None
        self.drop_once = True
        self.drop_ack_once = False
        self.completion_cum_ack = None
        self.drop_data_seqs = set()
        self.drop_sack_indices = set()
        self.data_sent = 0
        self.sack_sent = 0
        self._sack_seen = 0
        self._dropped_completion = 0
        # Bản sao khóa của bên nhận, chỉ để test đọc được gói SACK đã mã hóa;
        # có cửa sổ chống phát lại riêng nên không ảnh hưởng gói thật.
        self.spy = None

    def _payload(self, data):
        if self.spy is None:
            return data[HEADER.size:]
        try:
            return self.spy.open(data[:HEADER.size], data[HEADER.size:])
        except ValueError:
            return b""

    def sendto(self, data, address):
        if address != self.remote.address:
            raise OSError("unexpected destination")
        if len(data) >= HEADER.size:
            magic, kind, _, _, seq = HEADER.unpack_from(data)
            if magic == MAGIC and kind == DATA:
                self.data_sent += 1
                if seq == 3 and self.drop_once:
                    self.drop_once = False
                    return len(data)
                if seq in self.drop_data_seqs:
                    self.drop_data_seqs.remove(seq)
                    return len(data)
            elif magic == MAGIC and kind == ACK and seq == 3 and self.drop_ack_once:
                self.drop_ack_once = False
                return len(data)
            elif magic == MAGIC and kind == SACK:
                self.sack_sent += 1
                self._sack_seen += 1
                if self._sack_seen in self.drop_sack_indices:
                    self.drop_sack_indices.remove(self._sack_seen)
                    return len(data)
                parsed = _unpack_sack(self._payload(data))
                if (self.drop_ack_once and parsed is not None
                        and self.completion_cum_ack is not None
                        and parsed[0] == self.completion_cum_ack):
                    # Rớt cả cặp SACK hoàn tất để buộc sender gửi lại DATA vào _completed.
                    self._dropped_completion += 1
                    if self._dropped_completion >= 2:
                        self.drop_ack_once = False
                    return len(data)
        self.remote.manager.on_data_packet(data, self.address)
        return len(data)


class FakeManager:
    def __init__(self, address, remote_address):
        self.address = address
        self.remote_address = remote_address
        self._shared_socket = FakeSocket(address)
        self._shared_socket.manager = self
        self.on_data_packet = None
        self.session = None

    def get_endpoint(self, _peer_id):
        return self.remote_address

    def has_endpoint(self, address):
        return address == self.remote_address

    def get_session(self, address):
        return self.session if address == self.remote_address else None


def attach_sessions(a, b):
    """Gắn khóa phiên UDP cho hai FakeManager như sau khi đục lỗ thành công."""
    key_a, pub_a = new_keypair()
    key_b, pub_b = new_keypair()
    a.session = UdpSession(key_a, pub_b, "peer_b")
    b.session = UdpSession(key_b, pub_a, "peer_a")
    a._shared_socket.spy = UdpSession(key_b, pub_a)  # đọc gói a gửi cho b
    b._shared_socket.spy = UdpSession(key_a, pub_b)  # đọc gói b gửi cho a


def solo_session(manager):
    """Gắn khóa phiên cho một FakeManager đứng một mình; trả về khóa mở được gói nó gửi."""
    key_a, pub_a = new_keypair()
    key_b, pub_b = new_keypair()
    manager.session = UdpSession(key_a, pub_b, "peer_b")
    return UdpSession(key_b, pub_a)


class VirtualPath:
    """Đường truyền chạy bằng đồng hồ ảo, để kết quả không phụ thuộc máy chạy test nhanh hay chậm.

    Đóng vai module ``time``, socket gửi và hàng đợi ACK của ``_send_piece``. SACK của mỗi gói
    DATA về sau ``sack_delay(seq, lần_gửi)`` giây; ``None`` nghĩa là gói bị mất.
    """

    def __init__(self, sack_delay, tick=0.0):
        self.now = 1000.0
        self.sack_delay = sack_delay
        self.tick = tick  # > 0: chỉ thức dậy đúng nhịp này, như timer thô của Windows

    def monotonic(self):
        return self.now

    perf_counter = monotonic

    def sleep(self, seconds):
        self.now += seconds
        if self.tick:
            self.now = math.ceil(self.now / self.tick) * self.tick

    def sendto(self, packet, _address):
        seq = HEADER.unpack_from(packet)[4]
        delay = self.sack_delay(seq, self.attempts[seq])
        self.attempts[seq] += 1
        self.sent.append((self.now - self.started, seq))
        if delay is not None:
            heapq.heappush(self.arrivals, (self.now + delay, seq))

    def empty(self):
        return not self.arrivals or self.arrivals[0][0] > self.now

    def get_nowait(self):
        if self.empty():
            raise queue.Empty
        _, seq = heapq.heappop(self.arrivals)
        self.received.add(seq)
        cum_ack = next(i for i in itertools.count() if i not in self.received)
        return SACK, seq, _unpack_sack(_pack_sack(cum_ack, self.received))

    def get(self, timeout):
        arrival = self.arrivals[0][0] if self.arrivals else math.inf
        self.now = max(self.now, min(self.now + timeout, arrival))
        return self.get_nowait()

    def send_piece(self, transfer, address, packets=437):
        """Gửi một mảnh (mặc định 512 KiB); trả về [(giây từ lúc bắt đầu, seq)] của mọi gói DATA."""
        self.started, self.sent, self.attempts = self.now, [], Counter()
        self.arrivals, self.received = [], set()
        pm = SimpleNamespace(read_piece=lambda _piece: bytes(packets * CHUNK_SIZE))
        transfer.manager._shared_socket = self
        with patch("nat.udp_transfer.time", self):
            transfer._send_piece(b"\x03" * 8, 0, pm, address, self)
        return self.sent


class TestUDPTransfer(unittest.TestCase):
    def test_candidate_gathering_keeps_distinct_stun_mappings(self):
        class BoundSocket:
            def getsockname(self):
                return ("0.0.0.0", 6881)

        client = STUNClient(stun_servers=[("first", 3478), ("second", 3478)])
        client.last_server = ("first", 3478)
        primary = NATInfo("198.51.100.10", 10001, "192.168.1.10", 6881,
                          NATType.UNKNOWN)
        with patch("nat.stun_client._stun_request", return_value=("198.51.100.10", 20002)):
            candidates = client.gather_candidates(BoundSocket(), primary)
        self.assertEqual([(c["ip"], c["port"]) for c in candidates], [
            ("192.168.1.10", 6881), ("198.51.100.10", 10001),
            ("198.51.100.10", 20002),
        ])

    def test_punch_tries_alternate_candidate(self):
        class SendSocket:
            def __init__(self):
                self.sent = []

            def gettimeout(self):
                return 0.2

            def sendto(self, data, address):
                self.sent.append(address)

        sock = SendSocket()
        inbox = queue.Queue()
        alternate = ("203.0.113.2", 40002)
        inbox.put((build_punch_packet(ACK_PREFIX, "peer_B", new_keypair()[1]), alternate))
        puncher = UDPHolePuncher(6881, "peer_A", shared_socket=sock, incoming=inbox)
        success, _ = puncher.punch("203.0.113.2", 30001, "peer_B", 0.5,
                                   candidates=[{"ip": alternate[0], "port": alternate[1]}])
        self.assertTrue(success)
        self.assertIn(alternate, sock.sent)
        self.assertEqual(puncher.last_target_addr, alternate)

    def test_local_tracker_seeder_leecher_use_udp_for_file(self):
        """Đi qua tracker, punch, gói UDP và SHA-256 mà không nối TCP tới peer."""
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            meta_path = os.path.join(folder, "source.bin.meta.json")
            target_dir = os.path.join(folder, "downloads")
            original = os.urandom(100_000)
            with open(source, "wb") as handle:
                handle.write(original)
            save_metainfo(create_metainfo(source, piece_length=16_384), meta_path)
            with socket.socket() as port_socket:
                port_socket.bind(("127.0.0.1", 0))
                tracker_port = port_socket.getsockname()[1]
            tracker = TrackerServer("127.0.0.1", tracker_port)
            tracker.start()
            seeder = P2PClient("seeder_udp", 0, "127.0.0.1", tracker_port,
                               transport="udp")
            leecher = P2PClient("leecher_udp", 0, "127.0.0.1", tracker_port,
                                transport="udp")

            def local_stun(_stun, sock):
                port = sock.getsockname()[1]
                return NATInfo("127.0.0.1", port, "127.0.0.1", port, NATType.OPEN)

            def local_candidates(_stun, sock, _primary):
                return [{"ip": "127.0.0.1", "port": sock.getsockname()[1],
                         "type": "host"}]

            try:
                with patch.object(STUNClient, "get_public_endpoint", local_stun), \
                     patch.object(STUNClient, "gather_candidates", local_candidates):
                    seeder.start()
                    leecher.start()
                seeder.share_file(source, meta_path)
                leecher.download_file(meta_path, target_dir)
                info_hash = create_metainfo(source, piece_length=16_384)["info_hash"]
                deadline = time.monotonic() + 15
                while time.monotonic() < deadline:
                    if leecher._tasks[info_hash]["pm"].is_complete():
                        break
                    time.sleep(0.1)
                self.assertTrue(leecher._tasks[info_hash]["pm"].is_complete())
                with open(os.path.join(target_dir, "source.bin"), "rb") as handle:
                    self.assertEqual(hashlib.sha256(handle.read()).digest(),
                                     hashlib.sha256(original).digest())
            finally:
                leecher.stop()
                seeder.stop()
                tracker.stop()

    def test_piece_survives_lost_datagram_and_matches_sha256(self):
        data = os.urandom(70_000)
        info_hash = "ab" * 32
        meta = {"info_hash": info_hash, "info": {
            "name": "sample.bin", "file_size": len(data),
            "piece_length": len(data), "pieces": [hashlib.sha256(data).hexdigest()],
        }}
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            target = os.path.join(folder, "target.bin")
            with open(source, "wb") as handle:
                handle.write(data)
            seeder_pm = PieceManager(source, meta)
            seeder_pm.verify_all_pieces()
            leecher_pm = PieceManager(target, meta)
            a = FakeManager(("127.0.0.1", 11001), ("127.0.0.1", 11002))
            b = FakeManager(("127.0.0.1", 11002), ("127.0.0.1", 11001))
            a._shared_socket.remote = b._shared_socket
            b._shared_socket.remote = a._shared_socket
            attach_sessions(a, b)
            b._shared_socket.drop_ack_once = True
            b._shared_socket.completion_cum_ack = math.ceil(len(data) / CHUNK_SIZE)
            upload = UDPTransfer(a, lambda key: seeder_pm if key == info_hash else None)
            download = UDPTransfer(b, lambda _: None)
            stats = []
            upload.on_upload_stats = stats.append
            try:
                received = download.request_piece("seeder", info_hash, 0, len(data), timeout=5)
                self.assertEqual(received, data)
                self.assertFalse(a._shared_socket.drop_once)
                self.assertFalse(b._shared_socket.drop_ack_once)
                self.assertTrue(leecher_pm.write_piece(0, received))
                deadline = time.monotonic() + 3
                while upload._uploads and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertFalse(upload._uploads, "ACK cuối mất phải được xác nhận khi gói gửi lại")
                self.assertEqual(len(stats), 1)
                self.assertEqual(stats[0]["acked"], stats[0]["packets"])
                self.assertGreaterEqual(stats[0]["retransmissions"], 2)
                self.assertLess(stats[0]["rtt_samples"], stats[0]["acked"])
                self.assertGreater(stats[0]["rtt_avg_ms"], 0)
                with open(target, "rb") as handle:
                    self.assertEqual(hashlib.sha256(handle.read()).digest(),
                                     hashlib.sha256(data).digest())
            finally:
                upload.close()
                download.close()
                seeder_pm.close()
                leecher_pm.close()

    def test_four_piece_requests_overlap_and_verify_sha256(self):
        data = os.urandom(4 * 40_000)
        info_hash = "ef" * 32
        hashes = [hashlib.sha256(data[i:i + 40_000]).hexdigest()
                  for i in range(0, len(data), 40_000)]
        meta = {"info_hash": info_hash, "info": {
            "name": "parallel.bin", "file_size": len(data),
            "piece_length": 40_000, "pieces": hashes,
        }}
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            target = os.path.join(folder, "target.bin")
            with open(source, "wb") as handle:
                handle.write(data)
            seeder_pm = PieceManager(source, meta)
            seeder_pm.verify_all_pieces()
            leecher_pm = PieceManager(target, meta)
            a = FakeManager(("127.0.0.1", 11011), ("127.0.0.1", 11012))
            b = FakeManager(("127.0.0.1", 11012), ("127.0.0.1", 11011))
            a._shared_socket.remote = b._shared_socket
            b._shared_socket.remote = a._shared_socket
            attach_sessions(a, b)
            upload = UDPTransfer(a, lambda key: seeder_pm if key == info_hash else None,
                                 window=48)
            download = UDPTransfer(b, lambda _: None)
            try:
                with ThreadPoolExecutor(max_workers=4) as pool:
                    futures = [pool.submit(download.request_piece, "seeder", info_hash,
                                           i, 40_000, 5) for i in range(4)]
                    pieces = [future.result(timeout=7) for future in futures]
                for i, piece in enumerate(pieces):
                    self.assertIsNotNone(piece)
                    self.assertTrue(leecher_pm.write_piece(i, piece))
                with open(target, "rb") as handle:
                    self.assertEqual(hashlib.sha256(handle.read()).digest(),
                                     hashlib.sha256(data).digest())
            finally:
                upload.close()
                download.close()
                seeder_pm.close()
                leecher_pm.close()

    def test_upload_session_limit_stays_at_four(self):
        class AvailablePiece:
            num_pieces = 1

            def has_piece(self, _index):
                return True

        manager = FakeManager(("127.0.0.1", 11021), ("127.0.0.1", 11022))
        solo_session(manager)
        transfer = UDPTransfer(manager, lambda _hash: AvailablePiece())
        try:
            with patch("nat.udp_transfer.threading.Thread"):
                for index in range(5):
                    transfer._handle_request(index.to_bytes(8, "big"), 0,
                                             b"a" * 32, manager.remote_address)
            self.assertEqual(len(transfer._uploads), 4)
        finally:
            transfer.close()

    def test_sack_256bit_pack_and_unpack_covers_full_max_window(self):
        self.assertEqual(CHUNK_SIZE, 1200)
        self.assertEqual(WINDOW, 256)
        self.assertEqual(MAX_WINDOW, 256)
        received = set(range(10)) | {150, 266}
        payload = _pack_sack(10, received)
        self.assertEqual(len(payload), 36)
        cum_ack, words = _unpack_sack(payload)
        self.assertEqual(cum_ack, 10)
        sacked = {cum_ack + 1 + k for k in range(256) if (words[k >> 6] >> (k & 63)) & 1}
        self.assertEqual(sacked, {150, 266})
        self.assertIsNone(_unpack_sack(b"short"))

    def test_udp_fast_retransmit_and_sack_recover_under_heavy_loss(self):
        data = os.urandom(200 * 1024)
        info_hash = "99" * 32
        meta = {"info_hash": info_hash, "info": {
            "name": "heavy_loss.bin", "file_size": len(data),
            "piece_length": len(data), "pieces": [hashlib.sha256(data).hexdigest()],
        }}
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            with open(source, "wb") as handle:
                handle.write(data)
            seeder_pm = PieceManager(source, meta)
            seeder_pm.verify_all_pieces()
            a = FakeManager(("127.0.0.1", 11031), ("127.0.0.1", 11032))
            b = FakeManager(("127.0.0.1", 11032), ("127.0.0.1", 11031))
            a._shared_socket.remote = b._shared_socket
            b._shared_socket.remote = a._shared_socket
            attach_sessions(a, b)
            a._shared_socket.drop_once = False
            a._shared_socket.drop_data_seqs = {5, 25, 45, 65, 85, 105, 125, 145}
            b._shared_socket.drop_sack_indices = {2, 5}
            upload = UDPTransfer(a, lambda key: seeder_pm if key == info_hash else None)
            download = UDPTransfer(b, lambda _: None)
            try:
                started = time.monotonic()
                received = download.request_piece("seeder", info_hash, 0, len(data), timeout=5)
                elapsed = time.monotonic() - started
                self.assertIsNotNone(received)
                self.assertEqual(hashlib.sha256(received).digest(),
                                 hashlib.sha256(data).digest())
                self.assertLess(elapsed, 2.0)
                self.assertFalse(a._shared_socket.drop_data_seqs)
                self.assertFalse(b._shared_socket.drop_sack_indices)
                self.assertGreater(b._shared_socket.sack_sent, 0)
                self.assertLess(b._shared_socket.sack_sent * 3, a._shared_socket.data_sent)
                deadline = time.monotonic() + 2
                while upload._uploads and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertFalse(upload._uploads)
            finally:
                upload.close()
                download.close()
                seeder_pm.close()

    def test_packets_on_wire_are_encrypted_and_replay_is_dropped(self):
        """Gói UDP không lộ info_hash và nội dung mảnh; REQUEST phát lại bị bỏ."""
        data = os.urandom(5000)
        info_hash = "ab" * 32
        meta = {"info_hash": info_hash, "info": {
            "name": "wire.bin", "file_size": len(data),
            "piece_length": len(data), "pieces": [hashlib.sha256(data).hexdigest()],
        }}
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            with open(source, "wb") as handle:
                handle.write(data)
            seeder_pm = PieceManager(source, meta)
            seeder_pm.verify_all_pieces()
            a = FakeManager(("127.0.0.1", 11071), ("127.0.0.1", 11072))
            b = FakeManager(("127.0.0.1", 11072), ("127.0.0.1", 11071))
            a._shared_socket.remote = b._shared_socket
            b._shared_socket.remote = a._shared_socket
            a._shared_socket.drop_once = b._shared_socket.drop_once = False
            attach_sessions(a, b)
            wire = []
            for sock in (a._shared_socket, b._shared_socket):
                original = sock.sendto
                sock.sendto = (lambda orig: lambda d, addr: (wire.append(d), orig(d, addr))[1])(original)
            upload = UDPTransfer(a, lambda key: seeder_pm if key == info_hash else None)
            download = UDPTransfer(b, lambda _: None)
            try:
                self.assertEqual(download.request_piece("seeder", info_hash, 0, len(data), 5), data)
                captured = b"".join(wire)
                self.assertNotIn(bytes.fromhex(info_hash), captured)  # REQUEST đã mã hóa
                self.assertNotIn(data[:64], captured)                  # DATA đã mã hóa
                deadline = time.monotonic() + 3
                while upload._uploads and time.monotonic() < deadline:
                    time.sleep(0.05)
                request = next(d for d in wire if HEADER.unpack_from(d)[1] == REQUEST)
                sent_before = len(wire)
                upload.handle_packet(request, b.address)  # kẻ tấn công phát lại REQUEST cũ
                time.sleep(0.2)
                self.assertEqual(len(wire), sent_before, "REQUEST phát lại không được gửi lại mảnh")
            finally:
                upload.close()
                download.close()
                seeder_pm.close()

    def test_tampered_plaintext_or_unknown_packets_are_dropped(self):
        """Gói bị sửa phần đầu, gói bản rõ kiểu cũ và gói từ địa chỉ chưa có khóa đều bị bỏ."""
        a = FakeManager(("127.0.0.1", 11081), ("127.0.0.1", 11082))
        b = FakeManager(("127.0.0.1", 11082), ("127.0.0.1", 11081))
        a._shared_socket.remote = b._shared_socket
        b._shared_socket.remote = a._shared_socket
        attach_sessions(a, b)
        requests = []
        upload = UDPTransfer(a, lambda key: None)
        upload._handle_request = lambda *args: requests.append(args)
        try:
            header = HEADER.pack(MAGIC, REQUEST, b"n" * 8, 0, 0)
            good = header + b.session.seal(header, b"\xab" * 32)
            tampered = bytearray(good)
            tampered[14] ^= 1                                        # sửa số mảnh (AAD)
            upload.handle_packet(bytes(tampered), b.address)
            upload.handle_packet(header + b"\xab" * 32 + bytes(24), b.address)  # bản rõ kiểu cũ
            upload.handle_packet(good, ("127.0.0.1", 9))             # địa chỉ chưa có khóa
            self.assertEqual(requests, [])
            upload.handle_packet(good, b.address)
            self.assertEqual(len(requests), 1)
        finally:
            upload.close()

    def test_resume_after_pause_does_not_wait_for_abandoned_uploads(self):
        """Tạm dừng rồi tải tiếp: các phiên gửi cũ phải nhả chỗ ngay, kể cả khi lần này xin mảnh khác."""
        piece_length = 512 * 1024
        data = os.urandom(8 * piece_length)
        info_hash = "77" * 32
        pm = SimpleNamespace(num_pieces=8, has_piece=lambda _index: True,
                             read_piece=lambda i: data[i * piece_length:(i + 1) * piece_length])
        a = FakeManager(("127.0.0.1", 11051), ("127.0.0.1", 11052))
        b = FakeManager(("127.0.0.1", 11052), ("127.0.0.1", 11051))
        attach_sessions(a, b)
        a._shared_socket.remote = b._shared_socket
        b._shared_socket.remote = a._shared_socket
        upload = UDPTransfer(a, lambda _hash: pm)
        download = UDPTransfer(b, lambda _hash: None)
        paused = threading.Event()
        deliver = b.on_data_packet

        def pause_midway(packet, address):
            if a._shared_socket.data_sent > 100:  # chưa mảnh nào trong 4 mảnh xong (437 gói mỗi mảnh)
                paused.set()
            deliver(packet, address)

        b.on_data_packet = pause_midway

        def fetch(indexes, cancel_event=None):
            with ThreadPoolExecutor(4) as pool:
                return list(pool.map(lambda i: download.request_piece(
                    "seeder", info_hash, i, piece_length, cancel_event=cancel_event), indexes))

        try:
            self.assertEqual(fetch(range(4), paused), [None] * 4)
            started = time.monotonic()
            pieces = fetch(range(4, 8))
            self.assertLess(time.monotonic() - started, 5.0)
            self.assertEqual(b"".join(pieces), data[4 * piece_length:])
        finally:
            upload.close()
            download.close()

    def test_unknown_address_gets_no_reply_to_stray_data(self):
        manager = FakeManager(("127.0.0.1", 11061), ("127.0.0.1", 11062))
        transfer = UDPTransfer(manager, lambda _hash: None)
        header = HEADER.pack(MAGIC, DATA, b"x" * 8, 0, 0)
        packet = header + solo_session(manager).seal(header, b"data")
        with patch.object(manager._shared_socket, "sendto") as sendto:
            transfer.handle_packet(packet, ("203.0.113.9", 5000))
            sendto.assert_not_called()
            transfer.handle_packet(packet, manager.remote_address)
            sendto.assert_called_once()
        transfer.close()

    def test_upload_limit_is_per_peer_up_to_total_cap(self):
        """Mỗi peer tối đa 4 phiên upload song song và tổng toàn cục không vượt 16."""
        class AvailablePiece:
            num_pieces = 1

            def has_piece(self, _index):
                return True

        peers = [("127.0.0.1", 11042 + i) for i in range(5)]
        manager = FakeManager(("127.0.0.1", 11041), peers[0])
        manager.has_endpoint = lambda addr: addr in peers
        solo_session(manager)
        session = manager.session
        manager.get_session = lambda addr: session if addr in peers else None
        transfer = UDPTransfer(manager, lambda _hash: AvailablePiece())
        try:
            with patch("nat.udp_transfer.threading.Thread"):
                for index in range(5):
                    transfer._handle_request(index.to_bytes(8, "big"), 0,
                                             b"a" * 32, peers[0])
                self.assertEqual(len(transfer._uploads), 4)
                nonce_id = 5
                for peer in peers[1:]:
                    for _ in range(4):
                        transfer._handle_request(nonce_id.to_bytes(8, "big"), 0,
                                                 b"a" * 32, peer)
                        nonce_id += 1
                self.assertEqual(len(transfer._uploads), 16)
        finally:
            transfer.close()

    def test_handle_punch_signal_serializes_with_punch_lock_without_blocking_socket_lock(self):
        """Hai tín hiệu punch đồng thời được tuần tự hóa bằng _punch_lock và không giữ _socket_lock."""
        mgr = HolePunchManager(my_peer_id="peer_sync", local_port=0)
        state_lock = threading.Lock()
        active = 0
        max_active = 0
        socket_lock_free = []

        def fake_punch(remote_ip, remote_udp_port, remote_peer_id, timeout, candidates):
            nonlocal active, max_active
            with state_lock:
                active += 1
                max_active = max(max_active, active)
            acquired = mgr._socket_lock.acquire(blocking=False)
            socket_lock_free.append(acquired)
            if acquired:
                mgr._socket_lock.release()
            time.sleep(0.05)
            with state_lock:
                active -= 1
            mgr.puncher.last_target_addr = (remote_ip, remote_udp_port)
            mgr.puncher.last_peer_pubkey = new_keypair()[1]  # đục lỗ kèm khóa công khai
            return True, None

        with patch.object(mgr.puncher, "punch", side_effect=fake_punch):
            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(mgr.handle_punch_signal,
                                 {"peer_id": "p1", "ip": "127.0.0.1", "udp_port": 12001})
                f2 = pool.submit(mgr.handle_punch_signal,
                                 {"peer_id": "p2", "ip": "127.0.0.1", "udp_port": 12002})
                r1, r2 = f1.result(timeout=2), f2.result(timeout=2)
        self.assertEqual(max_active, 1)
        self.assertEqual(socket_lock_free, [True, True])
        self.assertTrue(r1["udp_success"] and r2["udp_success"])
        self.assertEqual(mgr.get_endpoint("p1"), ("127.0.0.1", 12001))
        self.assertEqual(mgr.get_endpoint("p2"), ("127.0.0.1", 12002))

    def test_engine_limits_parallel_pieces_and_cancels_on_failure(self):
        data = os.urandom(8 * 4096)
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            target = os.path.join(folder, "target.bin")
            with open(source, "wb") as handle:
                handle.write(data)
            meta = create_metainfo(source, piece_length=4096)
            pm = PieceManager(target, meta)

            class FakeTransfer:
                def __init__(self, fail=False):
                    self.fail = fail
                    self.lock = threading.Lock()
                    self.active = 0
                    self.maximum = 0
                    self.calls = []
                    self.barrier = threading.Barrier(4)

                def request_piece(self, _peer, _hash, index, _length,
                                  cancel_event=None):
                    with self.lock:
                        self.active += 1
                        self.maximum = max(self.maximum, self.active)
                        self.calls.append(index)
                    try:
                        if len(self.calls) <= 4:
                            self.barrier.wait(timeout=2)
                        if self.fail:
                            while index != 0 and not cancel_event.is_set():
                                time.sleep(0.01)
                            return None
                        time.sleep(0.01)
                        return data[index * 4096:(index + 1) * 4096]
                    finally:
                        with self.lock:
                            self.active -= 1

            transfer = FakeTransfer()
            engine = TransferEngine("leecher", "127.0.0.1", 8000, 6882, pm,
                                    transport="auto", udp_transfer=transfer,
                                    udp_parallel=4)
            engine.is_running = True
            engine.peer_node = None
            self.assertTrue(engine._download_udp_session("seeder"))
            self.assertEqual(transfer.maximum, 4)
            self.assertEqual(sorted(transfer.calls), list(range(8)))
            with open(target, "rb") as handle:
                self.assertEqual(hashlib.sha256(handle.read()).digest(),
                                 hashlib.sha256(data).digest())

            failed = FakeTransfer(fail=True)
            engine = TransferEngine("leecher", "127.0.0.1", 8000, 6882,
                                    PieceManager(os.path.join(folder, "failed.bin"), meta),
                                    transport="auto", udp_transfer=failed,
                                    udp_parallel=4, strategy="sequential")  # mảnh 0 phải nằm trong 4 mảnh đầu
            engine.is_running = True
            engine.peer_node = None
            self.assertFalse(engine._download_udp_session("seeder"))
            self.assertEqual(failed.calls.count(0), 3)
            self.assertEqual(failed.active, 0)
            pm.close()
            engine.piece_manager.close()  # Windows không xóa được tệp đang mở

    def test_engine_stop_cancels_parallel_udp_requests(self):
        data = os.urandom(4 * 4096)
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            with open(source, "wb") as handle:
                handle.write(data)
            pm = PieceManager(os.path.join(folder, "target.bin"),
                              create_metainfo(source, piece_length=4096))

            class WaitingTransfer:
                def __init__(self):
                    self.started = threading.Event()
                    self.lock = threading.Lock()
                    self.active = 0

                def request_piece(self, _peer, _hash, _index, _length,
                                  cancel_event=None):
                    with self.lock:
                        self.active += 1
                        if self.active == 4:
                            self.started.set()
                    try:
                        while not cancel_event.is_set():
                            time.sleep(0.01)
                        return None
                    finally:
                        with self.lock:
                            self.active -= 1

            transfer = WaitingTransfer()
            engine = TransferEngine("leecher", "127.0.0.1", 8000, 6882, pm,
                                    transport="udp", udp_transfer=transfer,
                                    udp_parallel=4)
            engine.is_running = True
            engine.peer_node = None
            worker = threading.Thread(target=engine._download_udp_session,
                                      args=("seeder",))
            worker.start()
            self.assertTrue(transfer.started.wait(timeout=2))
            engine.stop()
            worker.join(timeout=2)
            self.assertFalse(worker.is_alive())
            self.assertEqual(transfer.active, 0)

    def test_resume_rechecks_disk_instead_of_trusting_progress_json(self):
        data = b"good data"
        meta = {"info_hash": "cd" * 32, "info": {
            "name": "sample.bin", "file_size": len(data),
            "piece_length": len(data), "pieces": [hashlib.sha256(data).hexdigest()],
        }}
        with tempfile.TemporaryDirectory() as folder:
            target = os.path.join(folder, "sample.bin")
            pm = PieceManager(target, meta)
            engine = TransferEngine("leecher", "127.0.0.1", 8000, 6882, pm)
            with open(engine.progress_file, "w") as handle:
                json.dump({"info_hash": meta["info_hash"], "bitfield": [True]}, handle)
            engine._load_progress()
            self.assertFalse(pm.has_piece(0))
            pm.close()  # Windows không xóa được thư mục tạm khi tệp còn mở

    def test_tracker_rejects_bad_candidate_list(self):
        valid = [{"ip": "192.168.1.2", "port": 6881, "type": "host"}]
        self.assertEqual(TrackerServer._valid_candidates(valid), valid)
        self.assertEqual(TrackerServer._valid_candidates(valid * 9), [])
        self.assertEqual(TrackerServer._valid_candidates([
            {"ip": "not-ip", "port": 1}, {"ip": "1.2.3.4", "port": 70000}
        ]), [])

    def test_share_new_file_hashes_only_once(self):
        """Tạo mới .meta.json không gọi verify_all_pieces lần 2; dùng lại thì vẫn verify."""
        data = os.urandom(32 * 1024)
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            meta_path = os.path.join(folder, "source.bin.meta.json")
            with open(source, "wb") as handle:
                handle.write(data)

            tracker = TrackerServer("127.0.0.1", 0)
            tracker.start()
            client_new = P2PClient("seeder-new", 0, "127.0.0.1", tracker.port, transport="tcp")
            client_reuse = P2PClient("seeder-reuse", 0, "127.0.0.1", tracker.port, transport="tcp")
            stages = []
            try:
                with patch.object(STUNClient, "get_public_endpoint", return_value=None):
                    client_new.start()
                    client_reuse.start()
                with patch.object(PieceManager, "verify_all_pieces",
                                  autospec=True, wraps=PieceManager.verify_all_pieces) as verify:
                    info_hash = client_new.share_file(
                        source, meta_path,
                        progress_cb=lambda stage, done, total: stages.append((stage, done, total)),
                    )
                    self.assertEqual(verify.call_count, 0)
                pm_new = client_new._tasks[info_hash]["pm"]
                self.assertTrue(pm_new.is_complete())
                self.assertIn(("verify", pm_new.num_pieces, pm_new.num_pieces), stages)

                # Chia sẻ lại với .meta.json có sẵn phải kiểm tra SHA-256 trên đĩa.
                with patch.object(PieceManager, "verify_all_pieces",
                                  autospec=True, wraps=PieceManager.verify_all_pieces) as verify:
                    reuse_hash = client_reuse.share_file(source, meta_path)
                    self.assertEqual(verify.call_count, 1)
                self.assertTrue(client_reuse._tasks[reuse_hash]["pm"].is_complete())
            finally:
                client_reuse.stop()
                client_new.stop()
                tracker.stop()

    def test_new_download_skips_zero_file_hashing_while_resume_still_verifies(self):
        """Tải mới sạch bỏ qua verify_all_pieces; có .progress.json hoặc file cũ vẫn verify."""
        data = b"verify-on-resume"
        meta = {"info_hash": "ef" * 32, "info": {
            "name": "sample.bin", "file_size": len(data),
            "piece_length": len(data), "pieces": [hashlib.sha256(data).hexdigest()],
        }}
        with tempfile.TemporaryDirectory() as folder:
            # Trường hợp 1: file mới tinh, không có .progress.json -> bỏ qua verify.
            clean_target = os.path.join(folder, "clean.bin")
            clean_pm = PieceManager(clean_target, meta)
            clean_engine = TransferEngine("leecher", "127.0.0.1", 8000, 6882, clean_pm)
            with patch.object(clean_pm, "verify_all_pieces",
                              wraps=clean_pm.verify_all_pieces) as verify:
                clean_engine._load_progress()
                self.assertEqual(verify.call_count, 0)
            clean_pm.close()

            # Trường hợp 2: file mới nhưng có .progress.json -> bắt buộc verify trên đĩa.
            progress_target = os.path.join(folder, "with_progress.bin")
            progress_pm = PieceManager(progress_target, meta)
            progress_engine = TransferEngine("leecher", "127.0.0.1", 8000, 6882, progress_pm)
            with open(progress_engine.progress_file, "w") as handle:
                json.dump({"info_hash": meta["info_hash"], "bitfield": [True]}, handle)
            with patch.object(progress_pm, "verify_all_pieces",
                              wraps=progress_pm.verify_all_pieces) as verify:
                progress_engine._load_progress()
                self.assertEqual(verify.call_count, 1)
            self.assertFalse(progress_pm.has_piece(0))
            progress_pm.close()

            # Trường hợp 3: file đã tồn tại sẵn trên đĩa -> bắt buộc verify trên đĩa.
            existing_target = os.path.join(folder, "existing.bin")
            with open(existing_target, "wb") as handle:
                handle.write(data)
            existing_pm = PieceManager(existing_target, meta)
            existing_engine = TransferEngine("leecher", "127.0.0.1", 8000, 6882, existing_pm)
            with patch.object(existing_pm, "verify_all_pieces",
                              wraps=existing_pm.verify_all_pieces) as verify:
                existing_engine._load_progress()
                self.assertEqual(verify.call_count, 1)
            self.assertTrue(existing_pm.has_piece(0))
            existing_pm.close()

    def test_forged_out_of_bounds_sack_is_ignored(self):
        """SACK có cum_ack vượt total_packets bị bỏ qua, không xóa pending hay thoát sớm."""
        total_packets = 4
        data = os.urandom(total_packets * CHUNK_SIZE)
        info_hash = "11" * 32
        meta = {"info_hash": info_hash, "info": {
            "name": "forged_sack.bin", "file_size": len(data),
            "piece_length": len(data), "pieces": [hashlib.sha256(data).hexdigest()],
        }}
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            with open(source, "wb") as handle:
                handle.write(data)
            pm = PieceManager(source, meta)
            pm.verify_all_pieces()
            addr = ("127.0.0.1", 11052)
            manager = FakeManager(("127.0.0.1", 11051), addr)
            spy = solo_session(manager)
            acks = queue.Queue()
            received_chunks = {}
            forged_sent = threading.Event()

            def record_sendto(packet, _destination):
                magic, kind, _, _, seq = HEADER.unpack_from(packet)
                if magic == MAGIC and kind == DATA:
                    received_chunks[seq] = spy.open(packet[:HEADER.size], packet[HEADER.size:])
                    if seq == total_packets - 1 and not forged_sent.is_set():
                        forged_sent.set()
                        acks.put((SACK, seq, (total_packets + 10, (0, 0, 0, 0))))
                return len(packet)

            manager._shared_socket.sendto = record_sendto
            upload = UDPTransfer(manager, lambda key: pm if key == info_hash else None)
            stats = []
            upload.on_upload_stats = stats.append
            worker = threading.Thread(
                target=upload._send_piece,
                args=(b"\x01" * 8, 0, pm, addr, acks),
                daemon=True,
            )
            try:
                worker.start()
                self.assertTrue(forged_sent.wait(timeout=2.0))
                deadline = time.monotonic() + 1.0
                while not acks.empty() and time.monotonic() < deadline:
                    time.sleep(0.005)
                # Chờ ngắn (< RTO 0.35s) để chắc chắn _send_piece không thoát sớm sau SACK giả.
                time.sleep(0.05)
                self.assertTrue(worker.is_alive())
                self.assertEqual(stats, [])
                acks.put((SACK, total_packets - 1, (total_packets, (0, 0, 0, 0))))
                worker.join(timeout=2.0)
                self.assertFalse(worker.is_alive())
                self.assertEqual(len(stats), 1)
                self.assertEqual(stats[0]["acked"], total_packets)
                self.assertEqual(stats[0]["retransmissions"], 0)
                reassembled = b"".join(received_chunks[i] for i in range(total_packets))
                self.assertEqual(hashlib.sha256(reassembled).digest(),
                                 hashlib.sha256(data).digest())
            finally:
                upload.close()
                worker.join(timeout=1.0)
                pm.close()

    def test_duplicate_sacks_inside_rtx_cooldown_retransmit_once(self):
        """Các SACK lặp liên tiếp trong rtx_cooldown chỉ kích hoạt đúng 1 lần Fast Retransmit."""
        total_packets = 6
        data = os.urandom(total_packets * CHUNK_SIZE)
        info_hash = "22" * 32
        meta = {"info_hash": info_hash, "info": {
            "name": "dup_sack.bin", "file_size": len(data),
            "piece_length": len(data), "pieces": [hashlib.sha256(data).hexdigest()],
        }}
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            with open(source, "wb") as handle:
                handle.write(data)
            pm = PieceManager(source, meta)
            pm.verify_all_pieces()
            addr = ("127.0.0.1", 11062)
            manager = FakeManager(("127.0.0.1", 11061), addr)
            spy = solo_session(manager)
            acks = queue.Queue()
            sent_seqs = []
            received_chunks = {}
            injected = False
            _, dup_words = _unpack_sack(_pack_sack(0, {1, 2, 3}))

            def record_sendto(packet, _destination):
                nonlocal injected
                magic, kind, _, _, seq = HEADER.unpack_from(packet)
                if magic == MAGIC and kind == DATA:
                    sent_seqs.append(seq)
                    received_chunks[seq] = spy.open(packet[:HEADER.size], packet[HEADER.size:])
                    if seq == 4 and not injected:
                        injected = True
                        # 5 SACK lặp báo đã nhận {1,2,3} nhưng thiếu gói 0.
                        for _ in range(5):
                            acks.put((SACK, 3, (0, dup_words)))
                    elif seq == 0 and injected:
                        # Gói 0 gửi lại tới nơi thì bên nhận mới chốt đủ mảnh.
                        acks.put((SACK, total_packets - 1, (total_packets, (0, 0, 0, 0))))
                return len(packet)

            manager._shared_socket.sendto = record_sendto
            upload = UDPTransfer(manager, lambda key: pm if key == info_hash else None)
            stats = []
            upload.on_upload_stats = stats.append
            try:
                upload._send_piece(b"\x02" * 8, 0, pm, addr, acks)
                self.assertTrue(injected)
                self.assertEqual(len(stats), 1)
                self.assertEqual(stats[0]["acked"], total_packets)
                self.assertEqual(stats[0]["retransmissions"], 1)
                self.assertEqual(sent_seqs.count(0), 2)
                reassembled = b"".join(received_chunks[i] for i in range(total_packets))
                self.assertEqual(hashlib.sha256(reassembled).digest(),
                                 hashlib.sha256(data).digest())
            finally:
                upload.close()
                pm.close()


class TestAdaptiveWindow(unittest.TestCase):
    """Cửa sổ gửi tự dò theo đường truyền (đồng hồ ảo)."""

    RTT = 0.06
    PEER = ("203.0.113.5", 40000)
    OTHER_PEER = ("203.0.113.6", 40000)

    def setUp(self):
        self.path = VirtualPath(self.no_loss)
        self.transfer = self.make_transfer()

    def no_loss(self, _seq, _attempt):
        return self.RTT

    def make_transfer(self, **options):
        manager = FakeManager(("127.0.0.1", 11071), self.PEER)
        solo_session(manager)
        manager.get_session = lambda _address: manager.session  # dùng chung cho cả OTHER_PEER
        return UDPTransfer(manager, lambda _hash: None, **options)

    def opening_window(self, transfer=None, address=PEER):
        """Gửi một mảnh không mất gói; trả về số gói đã gửi trước khi SACK đầu tiên về."""
        self.path.sack_delay = self.no_loss
        sent = self.path.send_piece(transfer or self.transfer, address)
        return sum(1 for at, _ in sent if at < self.RTT - 1e-6)

    def test_next_piece_starts_with_window_learned_for_same_peer(self):
        self.assertEqual(self.opening_window(), 16)
        self.assertGreater(self.opening_window(), 64)
        self.assertEqual(self.opening_window(address=self.OTHER_PEER), 16)

    def test_failed_piece_makes_next_one_probe_from_scratch(self):
        self.opening_window()
        self.path.sack_delay = lambda _seq, _attempt: None  # người tải biến mất
        self.path.send_piece(self.transfer, self.PEER)
        self.assertEqual(self.opening_window(), 16)

    def test_each_hole_is_resent_as_soon_as_third_later_packet_arrives(self):
        """Nhiều gói mất cùng lúc thì lấp hết trong một lượt, không đợi lấp xong lỗ này mới tới lỗ kia."""
        lost = (20, 24, 30, 31, 47)
        self.path.sack_delay = lambda seq, attempt: None if seq in lost and not attempt else self.RTT
        sent = self.path.send_piece(self.transfer, self.PEER)
        for seq in lost:
            with self.subTest(seq=seq):
                times = [at for at, sent_seq in sent if sent_seq == seq]
                third_later = next(at for at, sent_seq in sent if sent_seq == seq + 3)
                self.assertEqual(len(times), 2)
                self.assertAlmostEqual(times[1], third_later + self.RTT, delta=0.006)

    def test_packet_lost_twice_is_resent_while_sacks_still_report_it(self):
        """SACK còn báo thiếu thì gửi lại tiếp sau một vòng đi-về, không chờ RTO (ở đây trên 90 ms)."""
        self.path.sack_delay = lambda seq, attempt: None if seq == 100 and attempt < 2 else self.RTT
        sent = self.path.send_piece(self.transfer, self.PEER)
        times = [at for at, seq in sent if seq == 100]
        self.assertEqual(len(times), 3)
        for earlier, later in itertools.pairwise(times):
            self.assertLess(later - earlier, 0.08)

    def test_window_does_not_grow_while_piece_is_too_short_to_fill_it(self):
        for _ in range(10):
            self.path.send_piece(self.transfer, self.PEER, packets=10)
        self.assertEqual(self.opening_window(), 16)

    def test_window_shrinks_only_when_one_round_loses_over_two_percent(self):
        """Cho phép mất 2% cửa sổ (ít nhất 1 gói) trong một vòng đi-về; quá mức đó mới giảm × 0,7."""
        # Mất ở cuối mảnh, nên cửa sổ không kịp tăng lại trước mảnh sau. Trường hợp cuối mất trọn phần
        # đuôi: không còn gói nào tới sau để SACK báo thiếu, chỉ có RTO phát hiện.
        for cap, lost, expected in ((16, range(425, 426), 16), (16, range(425, 427), 11),
                                    (256, range(425, 430), 256), (256, range(425, 431), 179),
                                    (256, range(425, 434), 179), (256, range(427, 437), 179)):
            with self.subTest(cap=cap, lost=lost):
                transfer = self.make_transfer(window=cap)
                for _ in range(3):  # đủ để cửa sổ lên tới trần
                    self.opening_window(transfer)
                self.path.sack_delay = lambda seq, attempt: None if seq in lost and not attempt else self.RTT
                self.path.send_piece(transfer, self.PEER)
                self.assertEqual(self.opening_window(transfer), expected)

    def test_losses_in_different_round_trips_are_not_added_up(self):
        """Hai gói lẻ mất cách nhau hơn một RTT (30 ms) là nhiễu, dù cùng nằm trong 50 ms."""
        self.path.sack_delay = lambda seq, attempt: None if seq in (380, 402) and not attempt else 0.03
        transfer = self.make_transfer(window=16)
        sent = self.path.send_piece(transfer, self.PEER)
        first, second = (next(at for at, seq in sent if seq == lost) for lost in (380, 402))
        self.assertTrue(0.03 < second - first < 0.05, second - first)
        self.assertEqual(self.opening_window(transfer), 16)

    def test_window_grows_by_one_packet_per_round_trip_after_shrinking(self):
        """Giảm rồi thì tăng từng gói một, kể cả ở các mảnh sau; tăng gấp đôi lại là gây nghẽn ngay."""
        for _ in range(3):
            self.opening_window()
        self.path.sack_delay = lambda seq, attempt: None if 200 <= seq < 220 and not attempt else self.RTT
        self.path.send_piece(self.transfer, self.PEER)
        started = self.path.now
        before = self.opening_window()
        round_trips = (self.path.now - started) / self.RTT
        self.assertLess(before, 185)
        self.assertLessEqual(self.opening_window() - before, round_trips)

    def test_slow_link_with_long_queue_sends_nothing_twice(self):
        """Đường gửi chậm, modem dồn hàng đợi dài: cửa sổ quá to làm RTT vượt RTO, gói bị tưởng là mất."""
        link_free_at = 0.0

        def queue_delay(_seq, _attempt):  # 8 ms mỗi gói, khoảng 5 Mbps chia cho 4 mảnh
            nonlocal link_free_at
            link_free_at = max(self.path.now, link_free_at) + 0.008
            return link_free_at - self.path.now + self.RTT

        self.path.sack_delay = queue_delay
        for _ in range(3):
            self.assertEqual(len(self.path.send_piece(self.transfer, self.PEER)), 437)

    def test_far_away_peer_still_gets_full_window(self):
        rtt = 0.3  # đường quốc tế, trễ do khoảng cách chứ không do hàng đợi
        self.path.sack_delay = lambda _seq, _attempt: rtt
        for _ in range(4):
            sent = self.path.send_piece(self.transfer, self.PEER)
        self.assertEqual(sum(1 for at, _ in sent if at < rtt - 1e-6), 256)

    def test_window_never_shrinks_below_eight(self):
        self.path.sack_delay = lambda seq, attempt: None if seq % 4 == 0 and not attempt else self.RTT
        for _ in range(5):
            self.path.send_piece(self.transfer, self.PEER)
        self.assertEqual(self.opening_window(), 8)

    def test_short_outage_shrinks_window_only_once(self):
        """Mất mạng 0,3 giây là một sự cố: gói gửi lại mà mất nữa không làm giảm thêm, và hồi phục ngay."""
        for _ in range(3):
            self.opening_window()
        back_online = self.path.now + 0.3
        self.path.sack_delay = lambda _seq, _attempt: self.RTT if self.path.now >= back_online else None
        self.assertLess(self.path.send_piece(self.transfer, self.PEER)[-1][0], 1.0)
        self.assertGreaterEqual(self.opening_window(), 179)

    def test_first_expiry_does_not_delay_packets_already_in_flight(self):
        """Gói đầu của đợt mất quá hạn làm RTO gấp đôi; các gói gửi trước lúc đó vẫn phải theo hạn cũ."""
        for _ in range(3):
            self.opening_window()
        # Mất trọn 100 gói cuối: không có gói nào tới sau để SACK báo thiếu, chỉ trông vào RTO (hơn 90 ms).
        self.path.sack_delay = lambda seq, attempt: None if seq >= 337 and not attempt else self.RTT
        sent = self.path.send_piece(self.transfer, self.PEER)
        for lost in (337, 380, 436):
            with self.subTest(lost=lost):
                first, second = (at for at, seq in sent if seq == lost)
                self.assertLess(second - first, 0.12)

    def test_sudden_rtt_rise_is_learned_within_one_piece(self):
        """RTT vọt quá RTO làm gói nào cũng bị tưởng là mất; mảnh kế tiếp phải hết gửi thừa."""
        for _ in range(3):
            self.opening_window()
        self.path.sack_delay = lambda _seq, _attempt: 2 * self.RTT
        self.path.send_piece(self.transfer, self.PEER)
        self.assertEqual(len(self.path.send_piece(self.transfer, self.PEER)), 437)

    def test_packets_beyond_sack_reach_are_not_resent_while_a_hole_persists(self):
        """SACK chỉ báo được 256 gói sau chỗ thiếu; gói xa hơn chưa được báo không có nghĩa là mất."""
        for _ in range(3):
            self.opening_window()
        self.path.sack_delay = lambda seq, attempt: None if seq == 100 and attempt < 3 else self.RTT
        sent = [seq for _, seq in self.path.send_piece(self.transfer, self.PEER)]
        self.assertEqual(sorted(sent), sorted([*range(437), 100, 100, 100]))

    def test_lan_rtt_is_not_inflated_by_coarse_windows_clock(self):
        """Windows trước Python 3.13: time.monotonic() nhảy từng bước 15,6 ms, RTT 2 ms đo ra 0 hoặc 15,6 ms."""
        path = VirtualPath(lambda _seq, _attempt: 0.002)
        path.monotonic = lambda: path.now // 0.015625 * 0.015625
        stats = []
        self.transfer.on_upload_stats = stats.append
        path.send_piece(self.transfer, self.PEER)
        self.assertLess(stats[0]["rtt_max_ms"], 5.0)

    def test_sack_held_back_by_receiver_is_not_mistaken_for_loss(self):
        """Bên nhận gom SACK 15 ms, timer thô còn trễ hơn: RTO phải chừa chỗ dù RTT rất đều."""
        self.path.sack_delay = lambda seq, _attempt: 0.1 if seq < 300 else 0.125
        self.assertEqual(len(self.path.send_piece(self.transfer, self.PEER)), 437)

    def test_resends_thin_out_when_receiver_disappears(self):
        """Người tải bấm tạm dừng thì seeder không được báo; không được dội lại các gói suốt 30 giây."""
        self.path.sack_delay = lambda seq, _attempt: self.RTT if seq < 100 and seq != 50 else None
        self.path.send_piece(self.transfer, self.PEER)
        self.assertLess(max(self.path.attempts.values()), 30)

    def test_window_is_spread_over_the_round_trip(self):
        for _ in range(3):
            self.opening_window()
        sent = self.path.send_piece(self.transfer, self.PEER)
        self.assertAlmostEqual(sum(1 for at, _ in sent if at < self.RTT / 2), 128, delta=8)

    def test_coarse_os_timer_does_not_slow_down_sending(self):
        """Windows đời cũ chỉ đánh thức mỗi 15,6 ms: ngủ lố bao nhiêu phải gửi bù bấy nhiêu."""
        self.path.tick = 1 / 64
        self.assertLess(self.path.send_piece(self.transfer, self.PEER)[-1][0], 0.6)


if __name__ == "__main__":
    unittest.main()
