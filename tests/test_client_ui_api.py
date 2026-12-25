"""Kiểm thử các API của P2PClient phục vụ giao diện: snapshot, preview, tạm dừng / tiếp tục / gỡ."""
import json
import os
import shutil
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from peer.client import P2PClient, STATE_DOWNLOADING, STATE_PAUSED, STATE_SEEDING, check_tracker
from storage.metainfo import create_metainfo, save_metainfo
from tracker.tracker_server import TrackerServer


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_until(predicate, timeout=15.0, interval=0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


class ClientUiApiTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="p2p_ui_")
        self.tracker_port = free_port()
        self.tracker = TrackerServer(host="127.0.0.1", port=self.tracker_port)
        self.tracker.start()
        self.clients = []

        self.source = os.path.join(self.tmp, "src", "data.bin")
        os.makedirs(os.path.dirname(self.source))
        with open(self.source, "wb") as f:
            f.write(os.urandom(512 * 1024 * 2 + 1234))  # 5 mảnh 256 KiB, mảnh cuối nhỏ hơn

    def tearDown(self):
        for c in self.clients:
            c.stop()
        self.tracker.stop()
        time.sleep(0.2)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _client(self, name):
        c = P2PClient(peer_id=name, listen_port=free_port(),
                      tracker_host="127.0.0.1", tracker_port=self.tracker_port)
        c.my_ip = "127.0.0.1"
        c.start()
        self.clients.append(c)
        return c

    def test_check_tracker(self):
        self.assertTrue(check_tracker("127.0.0.1", self.tracker_port))
        self.assertFalse(check_tracker("127.0.0.1", free_port(), timeout=0.5))

    def test_check_tracker_rejects_port_that_is_not_tracker(self):
        # Cổng TCP mở nhưng không trả lời theo giao thức Tracker → không được báo là OK.
        with socket.socket() as dummy:
            dummy.bind(("127.0.0.1", 0))
            dummy.listen()
            self.assertFalse(check_tracker("127.0.0.1", dummy.getsockname()[1], timeout=0.5))

    def test_share_reports_progress_and_download_completes(self):
        seeder = self._client("peer_seed")
        stages = []
        meta_path = os.path.join(self.tmp, "meta", "data.bin.meta.json")
        info_hash = seeder.share_file(self.source, meta_path,
                                      progress_cb=lambda s, d, t: stages.append((s, d, t)))
        self.assertIn(("hash", 5, 5), stages)
        self.assertIn(("verify", 5, 5), stages)

        snap = seeder.snapshot()
        self.assertEqual(snap["tasks"][0]["state"], STATE_SEEDING)
        self.assertEqual(snap["tasks"][0]["progress"], 100.0)

        leecher = self._client("peer_leech")
        dl_dir = os.path.join(self.tmp, "downloads")
        preview = leecher.preview_meta(meta_path, dl_dir)
        self.assertTrue(preview["tracker_ok"])
        self.assertEqual(preview["num_pieces"], 5)
        self.assertEqual(preview["peer_count"], 1)
        self.assertEqual(preview["seeder_count"], 1)
        self.assertIsNone(preview["resume_progress"])

        leecher.download_file(meta_path, dl_dir)
        self.assertTrue(wait_until(lambda: leecher.snapshot()["tasks"][0]["state"] == STATE_SEEDING))
        task = leecher.snapshot()["tasks"][0]
        self.assertEqual(task["have_pieces"], 5)
        self.assertEqual(task["downloaded_bytes"], os.path.getsize(self.source))

        # Seeder thấy leecher đã tải từ mình.
        self.assertTrue(wait_until(lambda: seeder.snapshot()["tasks"][0]["uploaded_bytes"] > 0))
        self.assertEqual(seeder.snapshot()["tracker_ok"], True)
        self.assertEqual(seeder.snapshot()["tasks"][0]["info_hash"], info_hash)

    def test_pause_resume_and_remove_without_peers(self):
        meta = create_metainfo(self.source, tracker_url=f"127.0.0.1:{self.tracker_port}")
        meta_path = os.path.join(self.tmp, "data.bin.meta.json")
        save_metainfo(meta, meta_path)

        leecher = self._client("peer_alone")
        dl_dir = os.path.join(self.tmp, "downloads")
        info_hash = leecher.download_file(meta_path, dl_dir)
        target = os.path.join(dl_dir, "data.bin")

        self.assertEqual(leecher.snapshot()["tasks"][0]["state"], STATE_DOWNLOADING)
        self.assertTrue(leecher.pause_task(info_hash))
        self.assertEqual(leecher.snapshot()["tasks"][0]["state"], STATE_PAUSED)
        self.assertTrue(os.path.exists(target + ".progress.json"))
        self.assertFalse(leecher.pause_task(info_hash))

        preview = leecher.preview_meta(meta_path, dl_dir)
        self.assertEqual(preview["resume_progress"], 0.0)
        self.assertTrue(preview["already_added"])

        self.assertTrue(leecher.resume_task(info_hash))
        self.assertEqual(leecher.snapshot()["tasks"][0]["state"], STATE_DOWNLOADING)

        self.assertTrue(leecher.remove_task(info_hash, delete_file=True))
        self.assertEqual(leecher.snapshot()["tasks"], [])
        self.assertTrue(wait_until(lambda: not os.path.exists(target), timeout=3))

    def _saved_meta(self):
        meta = create_metainfo(self.source, tracker_url=f"127.0.0.1:{self.tracker_port}")
        meta_path = os.path.join(self.tmp, "data.bin.meta.json")
        save_metainfo(meta, meta_path)
        dl_dir = os.path.join(self.tmp, "downloads")
        os.makedirs(dl_dir)
        return meta["info_hash"], meta_path, dl_dir

    def test_preview_reads_new_and_old_progress_files(self):
        info_hash, meta_path, dl_dir = self._saved_meta()
        client = self._client("peer_preview")
        # File có 5 mảnh; c0 = 11000 (000 là bit thừa).
        cases = [
            ("mới", {"num_pieces": 5, "bitfield_hex": "c0"}, 40.0),
            ("cũ", {"bitfield": [True, True, False, False, False]}, 40.0),
            ("sai độ dài", {"num_pieces": 5, "bitfield_hex": "c000"}, None),
            ("không phải hex", {"num_pieces": 5, "bitfield_hex": "zz"}, None),
        ]
        for name, fields, expected in cases:
            with self.subTest(name):
                with open(os.path.join(dl_dir, "data.bin.progress.json"), "w") as f:
                    json.dump({"info_hash": info_hash, **fields}, f)
                self.assertEqual(client.preview_meta(meta_path, dl_dir)["resume_progress"], expected)

    def _count_engines_started(self, client, action):
        """Gọi action từ hai luồng cùng lúc (như bấm đúp nút), đếm số lượt tải thật sự chạy."""
        started = []
        barrier = threading.Barrier(2)

        def run():
            barrier.wait()
            action()

        with patch.object(client, "_download_worker", lambda _hash, engine: started.append(engine)):
            threads = [threading.Thread(target=run) for _ in range(2)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            time.sleep(0.2)
        return len(started)

    def test_double_click_starts_one_download(self):
        _, meta_path, dl_dir = self._saved_meta()
        client = self._client("peer_double")
        self.assertEqual(
            self._count_engines_started(client, lambda: client.download_file(meta_path, dl_dir)), 1)

    def test_download_can_be_retried_after_failing_to_start(self):
        info_hash, meta_path, dl_dir = self._saved_meta()
        client = self._client("peer_retry")
        with patch("peer.client.PieceManager", side_effect=OSError("hết dung lượng")):
            with self.assertRaises(OSError):
                client.download_file(meta_path, dl_dir)
        client.download_file(meta_path, dl_dir)
        self.assertEqual(client.snapshot()["tasks"][0]["info_hash"], info_hash)

    def test_download_can_be_retried_after_name_clash(self):
        info_hash, meta_path, dl_dir = self._saved_meta()
        client = self._client("peer_clash")
        clash = os.path.join(dl_dir, "data.bin")
        os.makedirs(clash)  # nơi lưu đã có thư mục cùng tên với file cần tải
        with self.assertRaisesRegex(ValueError, "thư mục tên"):
            client.download_file(meta_path, dl_dir)
        os.rmdir(clash)
        client.download_file(meta_path, dl_dir)
        self.assertEqual(client.snapshot()["tasks"][0]["info_hash"], info_hash)

    def test_paused_download_saves_compact_progress(self):
        _, meta_path, dl_dir = self._saved_meta()
        # Trên đĩa đã có sẵn 2 mảnh đầu đúng, phần còn lại rỗng.
        with open(self.source, "rb") as f:
            first_two = f.read(2 * 256 * 1024)
        target = os.path.join(dl_dir, "data.bin")
        with open(target, "wb") as f:
            f.write(first_two)
            f.truncate(os.path.getsize(self.source))

        client = self._client("peer_partial")
        info_hash = client.download_file(meta_path, dl_dir)
        self.assertTrue(wait_until(lambda: client.snapshot()["tasks"][0]["have_pieces"] == 2))
        self.assertTrue(client.pause_task(info_hash))

        with open(target + ".progress.json") as f:
            saved = json.load(f)
        self.assertEqual((saved["num_pieces"], saved["bitfield_hex"]), (5, "c0"))
        self.assertEqual(client.preview_meta(meta_path, dl_dir)["resume_progress"], 40.0)


if __name__ == "__main__":
    unittest.main()
