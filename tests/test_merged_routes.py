"""Kiểm tra ghép lựa chọn peer vào NAT và báo cáo peer lỗi."""

import contextlib
import hashlib
import io
import os
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from nat.stun_client import NATType
from peer.transfer_engine import TransferEngine
from storage.metainfo import create_metainfo
from storage.piece_manager import PieceManager
from tracker.state import TrackerState


class MergedRoutesTests(unittest.TestCase):
    def test_route_measurements_are_independent(self):
        with tempfile.TemporaryDirectory() as temp:
            source = os.path.join(temp, "source.bin")
            with open(source, "wb") as handle:
                handle.write(os.urandom(8192))
            meta = create_metainfo(source, piece_length=1024)
            pm = PieceManager(os.path.join(temp, "target.bin"), meta)
            try:
                engine = TransferEngine("leecher", "localhost", 8000, 6881, pm)
                relay = engine._selectors["RELAY"]
                udp = engine._selectors["DIRECT_UDP"]
                relay.record_success("slow", 1024, 1.0)
                relay.record_success("fast", 1024, 0.1)
                self.assertEqual(relay.rank_peers([("slow", {}), ("fast", {})], 1024)[0][0],
                                 "fast")
                self.assertIsNone(udp.get_peer_stats("fast").estimated_rate)
            finally:
                pm.close()

    def test_udp_multiple_seeders_verify_sha_without_duplicate_requests(self):
        with tempfile.TemporaryDirectory() as temp:
            source = os.path.join(temp, "source.bin")
            data = os.urandom(16 * 1024)
            with open(source, "wb") as handle:
                handle.write(data)
            meta = create_metainfo(source, piece_length=1024)
            pm = PieceManager(os.path.join(temp, "target.bin"), meta)

            class FakeUDP:
                def __init__(self):
                    self.requests = []
                    self.lock = threading.Lock()

                def request_piece(self, peer_id, info_hash, index, length, **kwargs):
                    with self.lock:
                        self.requests.append((peer_id, index))
                    time.sleep(0.01)
                    return data[index * 1024:index * 1024 + length]

            udp = FakeUDP()
            try:
                engine = TransferEngine("leecher", "localhost", 8000, 6881, pm,
                                        transport="udp", udp_transfer=udp, udp_parallel=4)
                engine.is_running = True
                engine.peer_node = None
                self.assertTrue(engine._download_udp_session(["s1", "s2"]))
                self.assertEqual(len(udp.requests), pm.num_pieces)
                self.assertEqual({index for _, index in udp.requests}, set(range(pm.num_pieces)))
                self.assertEqual({peer for peer, _ in udp.requests}, {"s1", "s2"})
                self.assertEqual(sum(engine._selectors["DIRECT_UDP"].get_peer_stats(peer).pending_requests
                                     for peer in ("s1", "s2")), 0)
                with open(pm.target_file_path, "rb") as handle:
                    self.assertEqual(hashlib.sha256(handle.read()).digest(),
                                     hashlib.sha256(data).digest())
            finally:
                pm.close()

    def test_tracker_requires_two_current_swarm_reporters(self):
        state = TrackerState()
        info_hash = "a" * 64
        for peer in ("bad", "a", "b"):
            state.register_peer(info_hash, peer, "127.0.0.1", 6881)
        self.assertEqual(state.report_bad_peers(info_hash, "outsider", ["bad"]), [])
        self.assertEqual(state.report_bad_peers(info_hash, "a", ["bad"]), [])
        self.assertEqual(state.report_bad_peers(info_hash, "a", ["bad"]), [])
        self.assertEqual(state.report_bad_peers(info_hash, "b", ["bad"]), ["bad"])
        self.assertFalse(state.has_peer(info_hash, "bad"))


class PauseLogTests(unittest.TestCase):
    """Bấm tạm dừng không được in ra như một lỗi mạng."""

    PEER = {"peer_id": "seeder", "ip": "127.0.0.1", "port": 6881}

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        source = os.path.join(temp.name, "source.bin")
        self.data = os.urandom(8 * 1024)
        with open(source, "wb") as handle:
            handle.write(self.data)
        self.pm = PieceManager(os.path.join(temp.name, "target.bin"),
                               create_metainfo(source, piece_length=1024))
        self.addCleanup(self.pm.close)
        self.engine = TransferEngine("leecher", "localhost", 8000, 6881, self.pm, transport="auto")
        self.engine.is_running = True
        self.engine.peer_node = None

    def run_auto_route(self, announce, connect_tcp=lambda *_args, **_kwargs: None):
        """Chạy chế độ auto với tracker và kết nối TCP giả, không có đường UDP; trả về log đã in."""
        log = io.StringIO()
        with patch.object(self.engine, "_announce_to_tracker", side_effect=announce), \
                patch.object(self.engine, "_connect_and_handshake", side_effect=connect_tcp), \
                patch("peer.transfer_engine.time.sleep"), contextlib.redirect_stdout(log):
            self.engine._auto_worker_loop()
        return log.getvalue()

    def test_pause_on_direct_tcp_does_not_announce_relay(self):
        log = self.run_auto_route(lambda **_kwargs: [self.PEER], lambda *_args, **_kwargs: self.engine.stop())
        self.assertNotIn("chuyển RELAY", log)

    def test_pause_while_probing_udp_does_not_announce_relay(self):
        self.engine.nat_info = SimpleNamespace(nat_type=NATType.UNKNOWN)
        self.engine.udp_transfer = SimpleNamespace(manager=SimpleNamespace(get_endpoint=lambda _peer: None))
        self.engine.signal_channel = SimpleNamespace(is_connected=True,
                                                     request_punch=lambda _peer: self.engine.stop())
        log = io.StringIO()
        with contextlib.redirect_stdout(log):
            self.assertIsNone(self.engine._find_udp_peer([{**self.PEER, "left": 0, "udp_port": 40000}]))
        self.assertIn("Thử DIRECT_UDP", log.getvalue())
        self.assertNotIn("chuyển RELAY", log.getvalue())

    def test_pause_on_relay_is_not_reported_as_failure(self):
        answers = iter([[self.PEER], []])

        def announce(**_kwargs):
            peers = next(answers)
            if not peers:
                self.engine.stop()  # người dùng bấm tạm dừng khi đang ở nhánh relay
            return peers

        self.assertNotIn("Không tải được qua RELAY", self.run_auto_route(announce))

    def test_ten_relay_rounds_without_progress_are_reported(self):
        answers = iter([[self.PEER]] + [[]] * 10)
        self.assertIn("Không tải được qua RELAY sau 10 lượt", self.run_auto_route(lambda **_kwargs: next(answers)))
        self.assertFalse(self.engine.is_running)

    def test_pause_on_udp_is_not_reported_as_broken_route(self):
        def request_piece(_peer, _hash, index, length, cancel_event=None):
            return self.data[index * 1024:index * 1024 + length]

        real_write = self.pm.write_piece

        def write_then_pause(index, data):
            written = real_write(index, data)
            self.engine.stop()  # người dùng bấm tạm dừng đúng lúc một mảnh vừa ghi xong
            return written

        self.engine.udp_transfer = SimpleNamespace(request_piece=request_piece)
        log = io.StringIO()
        with patch.object(self.pm, "write_piece", side_effect=write_then_pause), \
                contextlib.redirect_stdout(log):
            self.assertFalse(self.engine._download_udp_session("seeder"))
        self.assertNotIn("chuyển RELAY", log.getvalue())


if __name__ == "__main__":
    unittest.main()
