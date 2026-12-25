"""Hai bên phải thấy tốc độ và peer của nhau, dù mảnh đi qua TCP, UDP hay relay."""
import os
import shutil
import tempfile
import time
import unittest
from unittest.mock import patch

from nat.stun_client import NATInfo, NATType, STUNClient
from peer.client import P2PClient
from peer.transfer_engine import TransferEngine
from storage.piece_manager import PieceManager
from tests.test_client_ui_api import free_port, wait_until
from tracker.tracker_server import TrackerServer

FILE_SIZE = 1024 * 1024 + 123


def local_stun(_stun, sock):
    port = sock.getsockname()[1]
    return NATInfo("127.0.0.1", port, "127.0.0.1", port, NATType.OPEN)


def local_candidates(_stun, sock, _primary):
    return [{"ip": "127.0.0.1", "port": sock.getsockname()[1], "type": "host"}]


class UploadSpeedTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="p2p_upload_")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        port = free_port()
        self.tracker = TrackerServer("127.0.0.1", port)
        self.tracker.start()
        self.addCleanup(self.tracker.stop)
        self.tracker_port = port

    def _client(self, name, transport):
        client = P2PClient(name, 0, "127.0.0.1", self.tracker_port, transport=transport)
        client.my_ip = "127.0.0.1"
        self.addCleanup(client.stop)
        client.start()
        return client

    def _start_transfer(self, transport):
        source = os.path.join(self.tmp, "data.bin")
        with open(source, "wb") as f:
            f.write(os.urandom(FILE_SIZE))
        meta = os.path.join(self.tmp, "data.bin.meta.json")
        seeder, leecher = self._client("seeder", transport), self._client("leecher", transport)
        seeder.share_file(source, meta)
        info_hash = leecher.download_file(meta, os.path.join(self.tmp, "dl"))
        return seeder, leecher, info_hash

    def _assert_seeder_sees_upload(self, transport, path):
        seeder, leecher, info_hash = self._start_transfer(transport)
        self.assertTrue(wait_until(lambda: leecher.snapshot()["tasks"][0]["progress"] == 100.0))
        self.assertEqual(leecher._tasks[info_hash]["engine"].current_path, path)

        wait_until(lambda: seeder.snapshot()["tasks"][0]["uploaded_bytes"] >= FILE_SIZE, timeout=2)
        snap = seeder.snapshot()
        task = snap["tasks"][0]
        self.assertEqual(task["uploaded_bytes"], FILE_SIZE)
        self.assertGreater(task["upload_rate"], 0)
        self.assertGreater(snap["upload_rate"], 0)
        return task

    def test_tcp(self):
        with patch.object(STUNClient, "get_public_endpoint", return_value=None):
            self._assert_seeder_sees_upload("auto", "DIRECT_TCP")

    def test_udp(self):
        with patch.object(STUNClient, "get_public_endpoint", local_stun), \
             patch.object(STUNClient, "gather_candidates", local_candidates):
            task = self._assert_seeder_sees_upload("udp", "DIRECT_UDP")
        # Người tải qua UDP cũng phải có trong bảng "Peer đang tải từ bạn".
        self.assertEqual([(p["peer_id"], p["ip"], p["sent"], p.get("path"), p.get("encrypted"))
                          for p in task["upload_peers"]],
                         [("leecher", "127.0.0.1", FILE_SIZE, "DIRECT_UDP", True)])

    def test_relay(self):
        with patch.object(STUNClient, "get_public_endpoint", return_value=None), \
             patch.object(TransferEngine, "_should_try_direct_tcp", return_value=False):
            self._assert_seeder_sees_upload("auto", "RELAY")

    def _assert_leecher_sees_seeder(self, transport, path, ip):
        write_piece = PieceManager.write_piece

        def slow_write(pm, index, data):
            time.sleep(0.2)  # Kéo dài lượt tải để kịp xem trạng thái giữa chừng
            return write_piece(pm, index, data)

        with patch.object(PieceManager, "write_piece", slow_write):
            _, leecher, info_hash = self._start_transfer(transport)

            def task():
                return leecher.snapshot()["tasks"][0]

            self.assertTrue(wait_until(lambda: 0 < task()["progress"] < 100))
            snap = task()
            self.assertEqual(snap["path"], path)
            self.assertEqual([(p["peer_id"], p["ip"], p["have"]) for p in snap["download_peers"]],
                             [("seeder", ip, snap["num_pieces"])])
            self.assertTrue(wait_until(lambda: task()["progress"] == 100.0))
        # Hết phiên tải thì peer không còn nằm trong danh sách.
        engine = leecher._tasks[info_hash]["engine"]
        self.assertTrue(wait_until(lambda: engine.snapshot()["peers"] == []))

    def test_leecher_sees_seeder_over_tcp(self):
        with patch.object(STUNClient, "get_public_endpoint", return_value=None):
            self._assert_leecher_sees_seeder("auto", "DIRECT_TCP", "127.0.0.1")

    def test_leecher_sees_seeder_over_udp(self):
        with patch.object(STUNClient, "get_public_endpoint", local_stun), \
             patch.object(STUNClient, "gather_candidates", local_candidates):
            self._assert_leecher_sees_seeder("udp", "DIRECT_UDP", "127.0.0.1")

    def test_leecher_sees_seeder_over_relay(self):
        # Socket relay chỉ cho biết IP của tracker, nên không hiện IP của peer.
        with patch.object(STUNClient, "get_public_endpoint", return_value=None), \
             patch.object(TransferEngine, "_should_try_direct_tcp", return_value=False):
            self._assert_leecher_sees_seeder("auto", "RELAY", None)


if __name__ == "__main__":
    unittest.main()
