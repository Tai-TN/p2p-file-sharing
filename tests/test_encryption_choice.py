"""Người dùng tự chọn mã hóa: chỉ gửi rõ khi cả hai máy cùng tắt và nối thẳng, relay luôn mã hóa."""

import os
import shutil
import socket
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import run_client
from nat.stun_client import STUNClient
from nat.udp_transfer import CHUNK_SIZE, HEADER, MAGIC, PLAIN_DATA, UDPTransfer
from peer.client import P2PClient
from peer.connection import PeerConnection
from peer.peer_node import PeerNode
from peer.transfer_engine import TransferEngine
from protocol.messages import MessageType, create_bitfield_msg, create_handshake_msg, recv_msg, send_msg
from protocol.secure import SecureChannel, new_keypair
from storage.metainfo import create_metainfo
from storage.piece_manager import PieceManager
from tests.test_client_ui_api import wait_until
from tests.test_udp_transfer import FakeManager, attach_sessions
from tests.test_upload_speed import local_candidates, local_stun
from tracker.tracker_server import TrackerServer

CHOICES = [(True, True), (True, False), (False, True), (False, False)]  # (máy gửi, máy tải) có bật mã hóa không


def marked_data(marker):
    """Đúng một mảnh toàn ``marker``; gói UDP cuối ngắn hơn cả phần mã hóa thêm vào."""
    return (marker * 7000)[:100 * CHUNK_SIZE + 5]


MARKER = b"NOI_DUNG_DE_NHAN_RA "
DATA = marked_data(MARKER)


class TransferTests(unittest.TestCase):
    """Tracker và các cặp client thật trên localhost, mọi byte gửi đi đều bị ghi lại."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="p2p_choice_")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.tracker = TrackerServer("127.0.0.1", 0)
        self.tracker.start()
        self.addCleanup(self.tracker.stop)
        self.wire = []
        for name in ("sendall", "sendto"):
            self.replace(socket.socket, name, lambda original, sock, data, *args: (
                self.wire.append(bytes(data)), original(sock, data, *args))[1])
        # Giữ kết nối mở thêm một chút để kịp xem máy gửi báo gì.
        self.replace(PieceManager, "write_piece", lambda original, *args: (time.sleep(0.3), original(*args))[1])

    def replace(self, target, name, wrapper):
        original = getattr(target, name)
        patcher = patch.object(target, name, lambda *args: wrapper(original, *args))
        patcher.start()
        self.addCleanup(patcher.stop)

    def transfer(self, transport, path, seeder_encrypts, leecher_encrypts):
        """Tải một lượt; trả về (đọc được trên dây?, máy tải báo mã hóa?, máy gửi báo mã hóa?)."""
        tag = f"{seeder_encrypts:d}{leecher_encrypts:d}"
        marker = f"NOI_DUNG_CUA_CAP_{tag} ".encode()
        source, target = os.path.join(self.dir, f"{tag}.bin"), os.path.join(self.dir, f"tai_{tag}")
        with open(source, "wb") as f:
            f.write(marked_data(marker))
        clients = [P2PClient(name + tag, 0, "127.0.0.1", self.tracker.port, advertise_ip="127.0.0.1",
                             transport=transport, encrypt=encrypts)
                   for name, encrypts in (("seeder", seeder_encrypts), ("leecher", leecher_encrypts))]
        seeder, leecher = clients
        seen = []

        def seeder_sees_leecher():
            seen[:] = seeder.snapshot()["tasks"][0]["upload_peers"]
            return bool(seen)

        try:
            for client in clients:
                client.start()
            seeder.share_file(source, source + ".meta.json")
            info_hash = leecher.download_file(source + ".meta.json", target)
            self.assertTrue(wait_until(seeder_sees_leecher))
            self.assertTrue(wait_until(lambda: leecher.snapshot()["tasks"][0]["progress"] == 100.0))
            engine = leecher._tasks[info_hash]["engine"]
            with open(os.path.join(target, f"{tag}.bin"), "rb") as f:
                self.assertEqual(f.read(), marked_data(marker))
            self.assertEqual((engine.current_path, seen[0]["path"]), (path, path))
            self.assertEqual("không mã hóa" in leecher.get_status_list()[0]["status"], not engine.path_encrypted)
            return marker in b"".join(self.wire), engine.path_encrypted, seen[0]["encrypted"]
        finally:
            for client in clients:
                client.stop()

    def assert_plain_only_when_both_opt_out(self, transport, path):
        with ThreadPoolExecutor(len(CHOICES)) as pool:
            results = pool.map(lambda choice: self.transfer(transport, path, *choice), CHOICES)
            self.assertEqual(dict(zip(CHOICES, results)), {
                (True, True): (False, True, True),
                (True, False): (False, True, True),
                (False, True): (False, True, True),
                (False, False): (True, False, False),
            })

    def test_direct_tcp(self):
        with patch.object(STUNClient, "get_public_endpoint", return_value=None):
            self.assert_plain_only_when_both_opt_out("auto", "DIRECT_TCP")

    def test_tcp_only_mode(self):
        with patch.object(STUNClient, "get_public_endpoint", return_value=None):
            self.assert_plain_only_when_both_opt_out("tcp", "DIRECT_TCP")

    def test_direct_udp(self):
        with patch.object(STUNClient, "get_public_endpoint", local_stun), \
                patch.object(STUNClient, "gather_candidates", local_candidates):
            self.assert_plain_only_when_both_opt_out("udp", "DIRECT_UDP")

    def test_relay_is_encrypted_even_when_both_opt_out(self):
        with patch.object(STUNClient, "get_public_endpoint", return_value=None), \
                patch.object(TransferEngine, "_should_try_direct_tcp", return_value=False):
            self.assertEqual(self.transfer("auto", "RELAY", False, False), (False, True, True))


class ForcedPlaintextTests(unittest.TestCase):
    """Máy đang bật mã hóa thì bên kia hay kẻ đứng giữa nói gì cũng không hạ về bản rõ được."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        source = os.path.join(folder.name, "data.bin")
        with open(source, "wb") as f:
            f.write(DATA)
        self.pm = PieceManager(source, create_metainfo(source))
        self.addCleanup(self.pm.close)
        self.pm.verify_all_pieces()
        self.info_hash = self.pm.metainfo["info_hash"]

    def test_seeder_ignores_a_request_for_plaintext(self):
        """Khi máy gửi đang bật mã hóa, hoặc đã tắt nhưng kết nối đi qua relay."""
        for encrypt, via_relay in ((True, False), (False, True)):
            with self.subTest(encrypt=encrypt, via_relay=via_relay):
                node = PeerNode("seeder", "127.0.0.1", 0, self.pm, encrypt=encrypt)
                node.start_listening()
                self.addCleanup(node.stop)
                private_key, pubkey = new_keypair()
                sock, served = socket.socketpair()
                sock.settimeout(5)
                node.serve_socket(served, ("127.0.0.1", 1), via_relay=via_relay)
                with sock:
                    send_msg(sock, create_handshake_msg(self.info_hash, "attacker", pubkey, plain=True))
                    response = recv_msg(sock)
                    self.assertNotIn("plain", response)
                    channel = SecureChannel(sock, private_key, response["pubkey"], self.info_hash,
                                            is_initiator=True)
                    self.assertEqual(recv_msg(channel)["type"], MessageType.BITFIELD.value)

    def test_leecher_ignores_an_offer_of_plaintext(self):
        server = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(server.close)
        received = []

        def fake_seeder():
            for _ in range(2):
                sock, _ = server.accept()
                with sock:
                    received.append(recv_msg(sock))
                    send_msg(sock, {"type": MessageType.HANDSHAKE_RESPONSE.value, "info_hash": self.info_hash,
                                    "peer_id": "attacker", "pubkey": new_keypair()[1], "plain": True})
                    send_msg(sock, create_bitfield_msg([True]))

        threading.Thread(target=fake_seeder, daemon=True).start()
        address = server.getsockname()
        sock = TransferEngine("leecher", "127.0.0.1", 1, 1, self.pm)._connect_and_handshake(*address)
        self.addCleanup(sock.close)
        self.assertIsInstance(sock, SecureChannel)
        # Chế độ tcp bắt tay ở PeerConnection: BITFIELD gửi rõ phải bị coi là hỏng.
        self.assertFalse(PeerConnection("leecher", "attacker", self.info_hash, *address).connect(timeout=2))
        self.assertEqual(["plain" in message for message in received], [False, False])

    def udp_pair(self, seeder_encrypts, leecher_encrypts):
        """Hai UDPTransfer nối nhau trong bộ nhớ; trả về cả danh sách gói máy gửi đã gửi."""
        a = FakeManager(("127.0.0.1", 12001), ("127.0.0.1", 12002))
        b = FakeManager(("127.0.0.1", 12002), ("127.0.0.1", 12001))
        attach_sessions(a, b)
        for here, there in ((a, b), (b, a)):
            here._shared_socket.remote = there._shared_socket
            here._shared_socket.drop_once = False
        seeder = UDPTransfer(a, lambda _hash: self.pm, encrypt=seeder_encrypts)
        leecher = UDPTransfer(b, lambda _hash: None, encrypt=leecher_encrypts)
        self.addCleanup(seeder.close)
        self.addCleanup(leecher.close)
        wire, deliver = [], a._shared_socket.sendto
        a._shared_socket.sendto = lambda data, addr: (wire.append(data), deliver(data, addr))[1]
        return a, b, seeder, leecher, wire

    def test_injected_plain_udp_data_is_accepted_only_by_a_machine_that_opted_out(self):
        for leecher_encrypts in (True, False):
            with self.subTest(leecher=leecher_encrypts):
                a, b, _, leecher, _ = self.udp_pair(True, leecher_encrypts)

                def attacker(request, _addr):
                    # Phần đầu gói để rõ nên người trên đường truyền thấy được mã phiên.
                    _, _, nonce, piece, _ = HEADER.unpack_from(request)
                    for seq in range(0, len(DATA) // CHUNK_SIZE + 1):
                        b.on_data_packet(HEADER.pack(MAGIC, PLAIN_DATA, nonce, piece, seq)
                                         + DATA[seq * CHUNK_SIZE:(seq + 1) * CHUNK_SIZE], a.address)

                a.on_data_packet = attacker
                got = leecher.request_piece("seeder", self.info_hash, 0, len(DATA), timeout=0.6)
                self.assertEqual(got, None if leecher_encrypts else DATA)

    def test_spoofed_plain_packet_does_not_make_a_seeder_send_plaintext(self):
        a, b, seeder, leecher, wire = self.udp_pair(False, True)
        seeder.handle_packet(HEADER.pack(MAGIC, PLAIN_DATA, b"n" * 8, 0, 0) + b"x", b.address)
        self.assertEqual(leecher.request_piece("seeder", self.info_hash, 0, len(DATA), timeout=5), DATA)
        self.assertNotIn(MARKER, b"".join(wire))


class CommandLineTests(unittest.TestCase):
    def test_encryption_is_on_unless_turned_off(self):
        for flags, expected in (([], True), (["--no-encrypt"], False)):
            with self.subTest(flags=flags), patch("run_client.P2PClient") as client, \
                    patch("run_client.os.makedirs"), patch("builtins.input", return_value="4"), \
                    patch("sys.argv", ["run_client.py", *flags]):
                run_client.main()
                self.assertIs(client.call_args.kwargs["encrypt"], expected)


if __name__ == "__main__":
    unittest.main()
