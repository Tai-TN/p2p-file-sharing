"""Kiểm thử mã hóa trên hệ thống thật (localhost): PeerNode từ chối bản rõ, dữ liệu trên
đường truyền không đọc được, và tải tệp ở chế độ TCP và chế độ tự động vẫn ra đúng tệp gốc."""

import os
import shutil
import socket
import tempfile
import time
import unittest

from peer.peer_node import PeerNode
from peer.transfer_engine import TransferEngine
from protocol.messages import create_handshake_msg, recv_msg, send_msg
from protocol.secure import new_keypair
from storage.metainfo import create_metainfo
from storage.piece_manager import PieceManager
from tracker.tracker_server import TrackerServer

MARKER = b"NOI_DUNG_BI_MAT_CUA_NHOM_PBL4 "


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class SecureEndToEndTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.source = os.path.join(self.dir, "source.bin")
        self.data = MARKER * 40000  # khoảng 1,2 MB, dễ nhận ra nếu lộ bản rõ
        with open(self.source, "wb") as f:
            f.write(self.data)

        self.tracker_port = free_port()
        self.tracker = TrackerServer(host="127.0.0.1", port=self.tracker_port, peer_timeout=10.0)
        self.tracker.start()
        self.addCleanup(self.tracker.stop)
        time.sleep(0.1)

        self.meta = create_metainfo(self.source, piece_length=256 * 1024,
                                    tracker_url=f"127.0.0.1:{self.tracker_port}")
        self.seed_pm = PieceManager(self.source, self.meta)
        self.addCleanup(self.seed_pm.close)
        self.seed_pm.verify_all_pieces()
        self.seed_port = free_port()
        self.seeder = PeerNode("seeder", "127.0.0.1", self.seed_port, self.seed_pm)
        self.seeder.start_listening()
        self.addCleanup(self.seeder.stop)

    def _raw_connect(self) -> socket.socket:
        sock = socket.create_connection(("127.0.0.1", self.seed_port), timeout=5)
        self.addCleanup(sock.close)
        return sock

    def test_handshake_without_pubkey_is_refused(self):
        sock = self._raw_connect()
        send_msg(sock, create_handshake_msg(self.meta["info_hash"], "old_peer"))  # bản cũ, không có pubkey
        with self.assertRaises((EOFError, ConnectionError, OSError)):
            recv_msg(sock)

    def test_bitfield_and_pieces_are_encrypted_on_the_wire(self):
        sock = self._raw_connect()
        _, pubkey = new_keypair()
        send_msg(sock, create_handshake_msg(self.meta["info_hash"], "sniffer", pubkey))
        response = recv_msg(sock)  # HANDSHAKE_RESPONSE vẫn là bản rõ
        self.assertIn("pubkey", response)
        send_msg(sock, {"type": "REQUEST", "piece_index": 0})  # bản rõ: máy gửi sẽ đóng kết nối
        raw = b""
        try:
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                raw += chunk
        except OSError:
            pass
        self.assertGreater(len(raw), 0)  # đã nhận BITFIELD dạng mã hóa
        self.assertNotIn(b"BITFIELD", raw)
        self.assertNotIn(MARKER, raw)

    def _download(self, transport: str) -> None:
        seed_engine = TransferEngine("seeder", "127.0.0.1", self.tracker_port,
                                     self.seed_port, self.seed_pm)
        seed_engine._announce_to_tracker(event="started")
        self.addCleanup(seed_engine.stop)

        target = os.path.join(self.dir, f"download-{transport}.bin")
        pm = PieceManager(target, self.meta)
        self.addCleanup(pm.close)
        port = free_port()
        node = PeerNode("leecher", "127.0.0.1", port, pm)
        node.start_listening()
        self.addCleanup(node.stop)
        engine = TransferEngine("leecher", "127.0.0.1", self.tracker_port, port, pm,
                                max_workers=2, transport=transport)
        self.addCleanup(engine.stop)

        self.assertTrue(engine.start_download(peer_node=node))
        with open(target, "rb") as f:
            self.assertEqual(f.read(), self.data)

    def test_download_tcp_mode_encrypted(self):
        self._download("tcp")

    def test_download_auto_mode_encrypted(self):
        self._download("auto")


if __name__ == "__main__":
    unittest.main()
