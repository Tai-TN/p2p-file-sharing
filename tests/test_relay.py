"""Kiểm tra tracker relay, xác thực và đường tải auto trên localhost."""

import hashlib
import os
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from nat.signaling import TrackerSignalChannel
from peer.client import P2PClient
from peer.transfer_engine import TransferEngine
from nat.stun_client import NATInfo, NATType
from protocol.auth import connect_tracker
from protocol.messages import (
    MessageType,
    create_bitfield_msg,
    create_choke_msg,
    create_piece_msg,
    recv_msg,
    send_msg,
)
from protocol.secure import SecureChannel, new_keypair
from storage.piece_manager import PieceManager
from tracker.tracker_server import TrackerServer


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.secret_patch = patch.dict(os.environ, {"P2P_TRACKER_SECRET": "test-secret"})
        self.secret_patch.start()
        self.tracker = TrackerServer("127.0.0.1", 0)
        self.tracker.start()

    def tearDown(self):
        self.tracker.stop()
        self.secret_patch.stop()

    def _request(self, message):
        with connect_tracker("127.0.0.1", self.tracker.port) as sock:
            self.assertTrue(send_msg(sock, message))
            return recv_msg(sock)

    def test_wrong_secret_is_rejected(self):
        with patch.dict(os.environ, {"P2P_TRACKER_SECRET": "wrong-secret"}):
            with self.assertRaises(PermissionError):
                connect_tracker("127.0.0.1", self.tracker.port)

    def test_invalid_join_and_session_limit(self):
        info_hash = "ab" * 32
        self.tracker.state.register_peer(info_hash, "leecher", "127.0.0.1", 5001)
        self.tracker.state.register_peer(info_hash, "seeder", "127.0.0.1", 5002)
        channel = TrackerSignalChannel("127.0.0.1", self.tracker.port, "seeder",
                                       "127.0.0.1", 0, 5002)
        self.assertTrue(channel.start())
        try:
            bad = self._request({"type": MessageType.RELAY_JOIN.value,
                                 "peer_id": "seeder", "session_id": "0" * 32,
                                 "join_token": "1" * 32})
            self.assertEqual(bad["type"], MessageType.RELAY_ERROR.value)
            with patch.object(self.tracker.relay, "MAX_SESSIONS", 0):
                limited = self._request({"type": MessageType.RELAY_OPEN.value,
                                         "peer_id": "leecher", "target_peer_id": "seeder",
                                         "info_hash": info_hash})
            self.assertIn("giới hạn", limited["reason"])
        finally:
            channel.stop()

    def test_pending_session_expires_and_cannot_join(self):
        info_hash = "cd" * 32
        self.tracker.state.register_peer(info_hash, "leecher", "127.0.0.1", 5001)
        self.tracker.state.register_peer(info_hash, "seeder", "127.0.0.1", 5002)
        invite = []
        channel = TrackerSignalChannel("127.0.0.1", self.tracker.port, "seeder",
                                       "127.0.0.1", 0, 5002)
        channel.on_relay_invite = invite.append
        self.assertTrue(channel.start())
        try:
            with patch.object(self.tracker.relay, "JOIN_TIMEOUT", 0.1):
                expired = self._request({"type": MessageType.RELAY_OPEN.value,
                                         "peer_id": "leecher", "target_peer_id": "seeder",
                                         "info_hash": info_hash})
            self.assertEqual(expired["type"], MessageType.RELAY_ERROR.value)
            self.assertIn("Hết hạn", expired["reason"])
            self.assertEqual(len(invite), 1)
            stale = self._request({"type": MessageType.RELAY_JOIN.value,
                                   "peer_id": "seeder",
                                   "session_id": invite[0]["session_id"],
                                   "join_token": invite[0]["join_token"]})
            self.assertEqual(stale["type"], MessageType.RELAY_ERROR.value)
        finally:
            channel.stop()

    def test_auto_falls_back_to_relay_without_stun_and_matches_hash(self):
        data = os.urandom(80 * 1024)
        with tempfile.TemporaryDirectory() as temp_dir:
            source = os.path.join(temp_dir, "source.bin")
            meta_path = os.path.join(temp_dir, "source.bin.meta.json")
            with open(source, "wb") as handle:
                handle.write(data)
            with patch("peer.client.STUNClient.get_public_endpoint", return_value=None):
                seeder = P2PClient("seeder", listen_port=0,
                                   tracker_host="127.0.0.1", tracker_port=self.tracker.port)
                leecher = P2PClient("leecher", listen_port=0,
                                    tracker_host="127.0.0.1", tracker_port=self.tracker.port)
                seeder.start()
                leecher.start()
            try:
                info_hash = seeder.share_file(source, meta_path)
                with patch.object(TransferEngine, "_connect_and_handshake", return_value=None):
                    leecher.download_file(meta_path, os.path.join(temp_dir, "downloads"))
                    deadline = time.monotonic() + 12.0
                    while time.monotonic() < deadline:
                        if leecher._tasks[info_hash]["pm"].is_complete():
                            break
                        time.sleep(0.05)
                self.assertTrue(leecher._tasks[info_hash]["pm"].is_complete())
                self.assertEqual(leecher._tasks[info_hash]["engine"].current_path, "RELAY")
                with open(os.path.join(temp_dir, "downloads", "source.bin"), "rb") as handle:
                    self.assertEqual(hashlib.sha256(handle.read()).digest(),
                                     hashlib.sha256(data).digest())
            finally:
                leecher.stop()
                seeder.stop()

    def test_auto_tries_udp_then_relays_after_probe_timeout(self):
        data = os.urandom(24 * 1024)
        with tempfile.TemporaryDirectory() as temp_dir:
            source = os.path.join(temp_dir, "source.bin")
            meta_path = os.path.join(temp_dir, "source.bin.meta.json")
            with open(source, "wb") as handle:
                handle.write(data)

            def fake_stun(_client, udp_sock):
                port = udp_sock.getsockname()[1]
                return NATInfo("127.0.0.1", port, "127.0.0.1", port, NATType.OPEN)

            with patch("peer.client.STUNClient.get_public_endpoint", autospec=True,
                       side_effect=fake_stun), \
                 patch("peer.client.STUNClient.gather_candidates", return_value=[]):
                seeder = P2PClient("seeder-udp", listen_port=0,
                                   tracker_host="127.0.0.1", tracker_port=self.tracker.port)
                leecher = P2PClient("leecher-udp", listen_port=0,
                                    tracker_host="127.0.0.1", tracker_port=self.tracker.port)
                seeder.start()
                leecher.start()
            try:
                info_hash = seeder.share_file(source, meta_path)
                with patch.object(TransferEngine, "_connect_and_handshake", return_value=None), \
                     patch.object(TransferEngine, "DIRECT_PROBE_TIMEOUT", 0.2), \
                     patch.object(TrackerSignalChannel, "request_punch", return_value=True) as punch:
                    leecher.download_file(meta_path, os.path.join(temp_dir, "downloads"))
                    deadline = time.monotonic() + 10.0
                    while time.monotonic() < deadline:
                        if leecher._tasks[info_hash]["pm"].is_complete():
                            break
                        time.sleep(0.05)
                self.assertTrue(punch.called)
                self.assertTrue(leecher._tasks[info_hash]["pm"].is_complete())
                self.assertEqual(leecher._tasks[info_hash]["engine"].current_path, "RELAY")
                with open(os.path.join(temp_dir, "downloads", "source.bin"), "rb") as handle:
                    self.assertEqual(handle.read(), data)
            finally:
                leecher.stop()
                seeder.stop()

    def test_auto_relays_after_three_failed_udp_piece_requests(self):
        data = os.urandom(40 * 1024)
        with tempfile.TemporaryDirectory() as temp_dir:
            source = os.path.join(temp_dir, "source.bin")
            meta_path = os.path.join(temp_dir, "source.bin.meta.json")
            with open(source, "wb") as handle:
                handle.write(data)

            def fake_stun(_client, udp_sock):
                port = udp_sock.getsockname()[1]
                return NATInfo("127.0.0.1", port, "127.0.0.1", port, NATType.OPEN)

            with patch("peer.client.STUNClient.get_public_endpoint", autospec=True,
                       side_effect=fake_stun), \
                 patch("peer.client.STUNClient.gather_candidates", return_value=[]):
                seeder = P2PClient("seeder-fallback", listen_port=0,
                                   tracker_host="127.0.0.1", tracker_port=self.tracker.port)
                leecher = P2PClient("leecher-fallback", listen_port=0,
                                    tracker_host="127.0.0.1", tracker_port=self.tracker.port)
                seeder.start()
                leecher.start()
            try:
                info_hash = seeder.share_file(source, meta_path)
                with patch.object(TransferEngine, "_connect_and_handshake", return_value=None), \
                     patch.object(TransferEngine, "_find_udp_peer", return_value="seeder-fallback"), \
                     patch.object(leecher._udp_transfer, "request_piece", return_value=None) as request:
                    leecher.download_file(meta_path, os.path.join(temp_dir, "downloads"))
                    deadline = time.monotonic() + 10.0
                    while time.monotonic() < deadline:
                        if leecher._tasks[info_hash]["pm"].is_complete():
                            break
                        time.sleep(0.05)
                self.assertEqual(request.call_count, 3)
                self.assertTrue(leecher._tasks[info_hash]["pm"].is_complete())
                self.assertEqual(leecher._tasks[info_hash]["engine"].current_path, "RELAY")
                with open(os.path.join(temp_dir, "downloads", "source.bin"), "rb") as handle:
                    self.assertEqual(hashlib.sha256(handle.read()).digest(),
                                     hashlib.sha256(data).digest())
            finally:
                leecher.stop()
                seeder.stop()

    def test_auto_uses_direct_tcp_when_reachable(self):
        data = os.urandom(12 * 1024)
        with tempfile.TemporaryDirectory() as temp_dir:
            source = os.path.join(temp_dir, "source.bin")
            meta_path = os.path.join(temp_dir, "source.bin.meta.json")
            with open(source, "wb") as handle:
                handle.write(data)
            with patch("peer.client.STUNClient.get_public_endpoint", return_value=None):
                seeder = P2PClient("direct-seeder", listen_port=0,
                                   tracker_host="127.0.0.1", tracker_port=self.tracker.port,
                                   advertise_ip="127.0.0.1")
                leecher = P2PClient("direct-leecher", listen_port=0,
                                    tracker_host="127.0.0.1", tracker_port=self.tracker.port,
                                    advertise_ip="127.0.0.1")
                seeder.start()
                leecher.start()
            try:
                info_hash = seeder.share_file(source, meta_path)
                leecher.download_file(meta_path, os.path.join(temp_dir, "downloads"))
                deadline = time.monotonic() + 8.0
                while time.monotonic() < deadline:
                    if leecher._tasks[info_hash]["pm"].is_complete():
                        break
                    time.sleep(0.05)
                self.assertTrue(leecher._tasks[info_hash]["pm"].is_complete())
                self.assertEqual(leecher._tasks[info_hash]["engine"].current_path, "DIRECT_TCP")
                with open(os.path.join(temp_dir, "downloads", "source.bin"), "rb") as handle:
                    self.assertEqual(handle.read(), data)
            finally:
                leecher.stop()
                seeder.stop()

    @staticmethod
    def _build_piece_manager(temp_dir, data, piece_length=4096):
        """
        Tạo PieceManager đích rỗng từ dữ liệu mẫu với piece_length nhỏ để test pipeline.

        Args:
            temp_dir: Thư mục tạm chứa file tải về.
            data: Toàn bộ nội dung file gốc.
            piece_length: Kích thước mỗi mảnh theo byte.

        Returns:
            Bộ (PieceManager, danh sách mảnh bytes gốc).
        """
        pieces = [data[i:i + piece_length] for i in range(0, len(data), piece_length)]
        metainfo = {
            "info_hash": hashlib.sha256(data).hexdigest(),
            "info": {
                "name": "pipeline.bin",
                "file_size": len(data),
                "piece_length": piece_length,
                "pieces": [hashlib.sha256(piece).hexdigest() for piece in pieces],
            },
        }
        target_path = os.path.join(temp_dir, "pipeline.bin")
        return PieceManager(target_path, metainfo), pieces

    def _run_pipeline_server(self, pieces, *, choke_first_batch=0, disconnect_after_batch=False):
        """
        Chạy server TCP giả lập chờ đủ ít nhất 2 REQUEST liên tiếp trước khi phản hồi.

        Args:
            pieces: Danh sách bytes từng mảnh.
            choke_first_batch: Số REQUEST đầu tiên trong batch pipeline bị trả CHOKE.
            disconnect_after_batch: True để đóng socket ngay sau khi nhận batch đầu.

        Returns:
            Bộ (port, server_thread, state_dict).
        """
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind(("127.0.0.1", 0))
        server_sock.listen(1)
        port = server_sock.getsockname()[1]
        state = {"first_batch": [], "error": None}

        def serve():
            try:
                server_sock.settimeout(3.0)
                raw_conn, _ = server_sock.accept()
                with raw_conn:
                    raw_conn.settimeout(2.0)
                    handshake = recv_msg(raw_conn)
                    # Bắt tay có trao đổi khóa như PeerNode thật; từ BITFIELD trở đi đều mã hóa.
                    private_key, my_pubkey = new_keypair()
                    conn = SecureChannel(raw_conn, private_key, handshake.get("pubkey"),
                                         handshake["info_hash"], is_initiator=False)
                    send_msg(raw_conn, {
                        "type": MessageType.HANDSHAKE_RESPONSE.value,
                        "info_hash": handshake["info_hash"],
                        "peer_id": "fake-seeder",
                        "pubkey": my_pubkey,
                    })
                    send_msg(conn, create_bitfield_msg([True] * len(pieces)))

                    # Gom tối thiểu 2 REQUEST trước khi trả bất kỳ PIECE/CHOKE nào để chứng minh pipeline.
                    buffered = []
                    while len(buffered) < 2:
                        msg = recv_msg(conn)
                        if msg.get("type") == MessageType.REQUEST.value:
                            buffered.append(msg["piece_index"])
                    state["first_batch"] = list(buffered)
                    if disconnect_after_batch:
                        return

                    for pos, idx in enumerate(buffered):
                        if pos < choke_first_batch:
                            send_msg(conn, create_choke_msg())
                        else:
                            send_msg(conn, create_piece_msg(idx, pieces[idx]))

                    while True:
                        try:
                            msg = recv_msg(conn)
                        except (EOFError, OSError):
                            break
                        if msg.get("type") != MessageType.REQUEST.value:
                            continue
                        idx = msg["piece_index"]
                        send_msg(conn, create_piece_msg(idx, pieces[idx]))
            except Exception as exc:
                state["error"] = exc
            finally:
                server_sock.close()

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        return port, thread, state

    def test_tcp_session_pipelines_multiple_requests_before_first_piece(self):
        """Đảm bảo _download_tcp_session gửi >= 2 REQUEST trước PIECE đầu và giải phóng pending."""
        data = os.urandom(6 * 4096)
        with tempfile.TemporaryDirectory() as temp_dir:
            pm, pieces = self._build_piece_manager(temp_dir, data, piece_length=4096)
            engine = TransferEngine("leecher", "127.0.0.1", self.tracker.port, 0, pm)
            engine.is_running = True
            engine.peer_node = None
            port, thread, state = self._run_pipeline_server(pieces)
            try:
                sock = engine._connect_and_handshake("127.0.0.1", port)
                self.assertIsNotNone(sock)
                ok = engine._download_tcp_session(sock, "fake-seeder", "DIRECT_TCP")
                thread.join(timeout=3.0)
                self.assertIsNone(state["error"])
                self.assertGreaterEqual(len(state["first_batch"]), 2)
                self.assertTrue(ok)
                self.assertTrue(pm.is_complete())
                with open(pm.target_file_path, "rb") as handle:
                    self.assertEqual(hashlib.sha256(handle.read()).digest(),
                                     hashlib.sha256(data).digest())
                stats = engine._selectors["DIRECT_TCP"].get_peer_stats("fake-seeder")
                self.assertEqual(stats.pending_requests, 0)
            finally:
                engine.stop()
                pm.close()

    def test_tcp_session_recovers_from_choke_mid_pipeline_and_releases_pending(self):
        """Đảm bảo _download_tcp_session phục hồi khi bị CHOKE giữa pipeline và không rò rỉ pending."""
        data = os.urandom(6 * 4096)
        with tempfile.TemporaryDirectory() as temp_dir:
            pm, pieces = self._build_piece_manager(temp_dir, data, piece_length=4096)
            engine = TransferEngine("leecher", "127.0.0.1", self.tracker.port, 0, pm)
            engine.is_running = True
            engine.peer_node = None
            port, thread, state = self._run_pipeline_server(pieces, choke_first_batch=1)
            try:
                sock = engine._connect_and_handshake("127.0.0.1", port)
                self.assertIsNotNone(sock)
                ok = engine._download_tcp_session(sock, "fake-seeder", "RELAY")
                thread.join(timeout=3.0)
                self.assertIsNone(state["error"])
                self.assertGreaterEqual(len(state["first_batch"]), 2)
                self.assertTrue(ok)
                self.assertTrue(pm.is_complete())
                with open(pm.target_file_path, "rb") as handle:
                    self.assertEqual(hashlib.sha256(handle.read()).digest(),
                                     hashlib.sha256(data).digest())
                stats = engine._selectors["RELAY"].get_peer_stats("fake-seeder")
                self.assertEqual(stats.pending_requests, 0)
            finally:
                engine.stop()
                pm.close()

    def test_tcp_session_mid_pipeline_disconnect_records_single_failure(self):
        """Đảm bảo ngắt kết nối giữa pipeline chỉ ghi nhận 1 lần lỗi và release đủ pending."""
        data = os.urandom(6 * 4096)
        with tempfile.TemporaryDirectory() as temp_dir:
            pm, pieces = self._build_piece_manager(temp_dir, data, piece_length=4096)
            engine = TransferEngine("leecher", "127.0.0.1", self.tracker.port, 0, pm)
            engine.is_running = True
            engine.peer_node = None
            port, thread, state = self._run_pipeline_server(pieces, disconnect_after_batch=True)
            try:
                sock = engine._connect_and_handshake("127.0.0.1", port)
                self.assertIsNotNone(sock)
                ok = engine._download_tcp_session(sock, "fake-seeder", "RELAY")
                thread.join(timeout=3.0)
                self.assertIsNone(state["error"])
                self.assertGreaterEqual(len(state["first_batch"]), 2)
                self.assertFalse(ok)
                stats = engine._selectors["RELAY"].get_peer_stats("fake-seeder")
                self.assertEqual(stats.pending_requests, 0)
                self.assertEqual(stats.failure_count, 1)
            finally:
                engine.stop()
                pm.close()

    def test_auto_skips_private_tcp_for_different_public_ip_but_keeps_same_lan_and_loopback(self):
        """Kiểm tra _should_try_direct_tcp chỉ bỏ qua LAN riêng khác public IP."""
        data = b"route-check"
        with tempfile.TemporaryDirectory() as temp_dir:
            pm, _ = self._build_piece_manager(temp_dir, data, piece_length=len(data))
            nat_info = NATInfo("203.0.113.1", 40000, "192.168.1.2", 6881, NATType.OPEN)
            engine = TransferEngine("leecher", "127.0.0.1", self.tracker.port, 0, pm,
                                    nat_info=nat_info)
            try:
                # Peer ở LAN khác (private IP + public IP khác nhau) -> bỏ qua direct TCP.
                self.assertFalse(engine._should_try_direct_tcp({
                    "ip": "192.168.1.9", "public_ip": "198.51.100.2",
                }))
                # Cùng LAN (cùng public IP) -> vẫn thử direct TCP.
                self.assertTrue(engine._should_try_direct_tcp({
                    "ip": "192.168.1.9", "public_ip": "203.0.113.1",
                }))
                # Loopback -> vẫn thử direct TCP.
                self.assertTrue(engine._should_try_direct_tcp({
                    "ip": "127.0.0.1", "public_ip": "198.51.100.2",
                }))
                # IP public (--advertise-ip) -> vẫn thử direct TCP dù public_ip khác.
                self.assertTrue(engine._should_try_direct_tcp({
                    "ip": "203.0.113.9", "public_ip": "198.51.100.2",
                }))
                # Thiếu public_ip -> không đủ bằng chứng để bỏ qua nên vẫn thử.
                self.assertTrue(engine._should_try_direct_tcp({"ip": "192.168.1.9"}))
                # IP không hợp lệ -> bỏ qua.
                self.assertFalse(engine._should_try_direct_tcp({
                    "ip": "not-an-ip", "public_ip": "198.51.100.2",
                }))
            finally:
                pm.close()

    def test_symmetric_nat_skips_udp_probe_and_uses_relay_immediately(self):
        """Kiểm tra NAT đối xứng đặt NATType.SYMMETRIC và bỏ qua thử đục lỗ UDP."""
        data = b"sym-nat"
        with tempfile.TemporaryDirectory() as temp_dir:
            pm, _ = self._build_piece_manager(temp_dir, data, piece_length=len(data))

            def fake_stun(_client, udp_sock):
                port = udp_sock.getsockname()[1]
                return NATInfo("203.0.113.1", port, "192.168.1.2", port, NATType.UNKNOWN)

            different_srflx = [
                {"ip": "192.168.1.2", "port": 6881, "type": "host"},
                {"ip": "203.0.113.1", "port": 40001, "type": "srflx"},
                {"ip": "203.0.113.1", "port": 40002, "type": "srflx"},
            ]
            client = P2PClient("sym-leecher", listen_port=0,
                               tracker_host="127.0.0.1", tracker_port=self.tracker.port)
            try:
                with patch("peer.client.STUNClient.get_public_endpoint", autospec=True,
                           side_effect=fake_stun), \
                     patch("peer.client.STUNClient.gather_candidates",
                           return_value=different_srflx):
                    client.start()
                self.assertEqual(client.nat_info.nat_type, NATType.SYMMETRIC)
                self.assertTrue(client._signal_channel.is_connected)

                engine = client._new_engine(pm)
                engine.is_running = True
                peers = [{"peer_id": "seeder", "left": 0, "udp_port": 45000}]
                with patch.object(client._signal_channel, "request_punch") as punch:
                    found = engine._find_udp_peer(peers)
                self.assertIsNone(found)
                punch.assert_not_called()
            finally:
                client.stop()
                pm.close()


if __name__ == "__main__":
    unittest.main()
