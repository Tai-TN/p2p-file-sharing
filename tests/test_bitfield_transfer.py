"""Kiểm thử bộ tải: chỉ nhận bitfield có đúng số mảnh của file."""
import os
import socket
import tempfile
import threading
import unittest

from peer.transfer_engine import TransferEngine
from protocol.messages import create_bitfield_msg, recv_msg, send_msg
from protocol.secure import SecureChannel, new_keypair
from storage.metainfo import create_metainfo
from storage.piece_manager import PieceManager


class BitfieldPieceCountTest(unittest.TestCase):
    NUM_PIECES = 4

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        source = os.path.join(tmp.name, "source.bin")
        with open(source, "wb") as f:
            f.write(os.urandom(self.NUM_PIECES * 1024))
        meta = create_metainfo(source, piece_length=1024)
        pm = PieceManager(os.path.join(tmp.name, "target.bin"), meta)
        self.addCleanup(pm.close)
        self.engine = TransferEngine("leecher", "127.0.0.1", 1, 0, pm)
        self.engine.is_running = True

    def _fake_seeder(self, bitfield_length):
        """Seeder giả gửi bitfield dài tùy ý; ghi lại loại thông điệp nhận được sau đó."""
        server = socket.create_server(("127.0.0.1", 0))
        server.settimeout(3.0)
        received = []

        def serve():
            with server:
                conn, _ = server.accept()
                with conn:
                    conn.settimeout(2.0)
                    handshake = recv_msg(conn)
                    private_key, pubkey = new_keypair()
                    send_msg(conn, {"type": "HANDSHAKE_RESPONSE", "info_hash": handshake["info_hash"],
                                    "peer_id": "seeder", "pubkey": pubkey})
                    secure = SecureChannel(conn, private_key, handshake["pubkey"],
                                           handshake["info_hash"], is_initiator=False)
                    send_msg(secure, create_bitfield_msg([True] * bitfield_length))
                    try:
                        while True:
                            received.append(recv_msg(secure)["type"])
                            if received[-1] == "REQUEST":
                                return
                    except (EOFError, OSError):
                        pass

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        return server.getsockname()[1], thread, received

    def test_direct_session_requests_nothing_when_count_differs(self):
        for length in (self.NUM_PIECES - 1, self.NUM_PIECES + 1):
            with self.subTest(length=length):
                port, thread, received = self._fake_seeder(length)
                sock = self.engine._connect_and_handshake("127.0.0.1", port)
                self.assertIsNotNone(sock)
                self.assertFalse(self.engine._download_tcp_session(sock, "seeder", "DIRECT_TCP"))
                thread.join(3.0)
                self.assertNotIn("REQUEST", received)

    def test_peer_is_only_added_when_count_matches(self):
        for length, accepted in ((self.NUM_PIECES - 1, False), (self.NUM_PIECES + 1, False),
                                 (self.NUM_PIECES, True)):
            with self.subTest(length=length):
                port, thread, _ = self._fake_seeder(length)
                peer_id = f"seeder-{length}"
                self.engine._update_peer_connections(
                    [{"peer_id": peer_id, "ip": "127.0.0.1", "port": port}])
                thread.join(3.0)
                self.assertEqual(peer_id in self.engine.connected_peers, accepted)


if __name__ == "__main__":
    unittest.main()
