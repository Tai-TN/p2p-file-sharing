"""Danh sách file phải còn nguyên sau khi đóng và mở lại app (tasks.json)."""
import os
import shutil
import socket
import tempfile
import time
import unittest

from app.config import AppConfig
from app.log_buffer import LogBuffer
from app.peer_api import PeerApi
from storage.metainfo import create_metainfo, save_metainfo
from tracker.tracker_server import TrackerServer


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_until(condition, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return bool(condition())


class RestoreTasksTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="p2p_restore_")
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.data = os.path.join(self.dir, "data")
        self.tracker_port = free_port()

    def start_tracker(self):
        tracker = TrackerServer(host="127.0.0.1", port=self.tracker_port, peer_timeout=10.0)
        tracker.start()
        self.addCleanup(tracker.stop)
        time.sleep(0.1)

    def open_app(self, start=True, **settings):
        cfg = AppConfig(self.data)
        cfg.values.update(tracker_host="127.0.0.1", tracker_port=self.tracker_port,
                          listen_port=free_port())
        cfg.values.update(settings)
        api = PeerApi(cfg, LogBuffer())
        api._client.my_ip = "127.0.0.1"
        self.addCleanup(api._shutdown)
        if start:
            api._start()
        return api

    def saved(self):
        return [(t["type"], t["file_path"], t["paused"]) for t in AppConfig(self.data).load_tasks()]

    def entry(self, name, kind="Share", folder="nguon", paused=False):
        """Tạo file nguồn + meta và trả về mục tương ứng trong tasks.json."""
        source = os.path.join(self.dir, folder, name)
        os.makedirs(os.path.dirname(source), exist_ok=True)
        with open(source, "wb") as f:
            f.write(os.urandom(5000))
        meta_path = os.path.join(self.dir, name + ".meta.json")
        save_metainfo(create_metainfo(source), meta_path)
        path = source if kind == "Share" else os.path.join(self.dir, "tai_ve", name)
        return {"type": kind, "meta_path": meta_path, "file_path": path, "paused": paused}

    def save(self, *entries):
        AppConfig(self.data).save_tasks(list(entries))
        return self.saved()

    @staticmethod
    def listed(api):
        return sorted((t["type"], t["file_path"]) for t in api.get_state()["client"]["tasks"])

    def test_interface_asking_for_state_before_restore_keeps_the_list(self):
        self.start_tracker()
        share, download = self.entry("a.bin"), self.entry("b.bin", "Download", paused=True)
        before = self.save(share, download)
        api = self.open_app(start=False)
        api.get_state()  # giao diện hỏi trạng thái trước khi app khôi phục xong
        self.assertCountEqual(self.saved(), before)
        api._start()
        expected = sorted((t["type"], t["file_path"]) for t in (share, download))
        self.assertTrue(wait_until(lambda: self.listed(api) == expected), self.listed(api))
        api._shutdown()
        self.assertCountEqual(self.saved(), before)

    def test_busy_port_keeps_the_list(self):
        before = self.save(self.entry("a.bin"))
        with socket.socket() as busy:
            busy.bind(("0.0.0.0", 0))
            busy.listen()
            api = self.open_app(listen_port=busy.getsockname()[1])
            self.assertIsNotNone(api.get_state()["start_error"])
            api._shutdown()
        self.assertEqual(self.saved(), before)

    def test_share_survives_a_session_without_tracker(self):
        share = self.entry("a.bin")
        before = self.save(share)
        api = self.open_app()  # tracker đang tắt
        self.assertTrue(wait_until(lambda: any(j["state"] == "error" for j in api.get_state()["jobs"])))
        api._shutdown()
        self.assertEqual(self.saved(), before)
        self.start_tracker()
        api = self.open_app()
        self.assertTrue(wait_until(lambda: self.listed(api) == [("Share", share["file_path"])]))

    def test_unplugged_drive_is_kept_but_deleted_file_is_forgotten(self):
        self.start_tracker()
        unplugged = self.entry("usb.bin", folder="usb")
        deleted = self.entry("xoa.bin")
        alive = self.entry("giu.bin")
        self.save(unplugged, deleted, alive)
        os.rename(os.path.join(self.dir, "usb"), os.path.join(self.dir, "usb_da_rut"))
        os.remove(deleted["file_path"])
        api = self.open_app()
        self.assertTrue(wait_until(lambda: self.listed(api) == [("Share", alive["file_path"])]))
        api._shutdown()
        self.assertCountEqual([path for _, path, _ in self.saved()],
                              [unplugged["file_path"], alive["file_path"]])

    def test_removed_file_does_not_come_back(self):
        self.start_tracker()
        self.save(self.entry("a.bin"), self.entry("b.bin", "Download", paused=True))
        api = self.open_app()
        self.assertTrue(wait_until(lambda: len(self.listed(api)) == 2))
        for task in api.get_state()["client"]["tasks"]:
            self.assertTrue(api.remove(task["info_hash"])["ok"])
        self.assertEqual(self.saved(), [])
        api._shutdown()
        self.assertEqual(self.saved(), [])

    def test_damaged_entries_do_not_break_the_app(self):
        AppConfig(self.data).save_tasks([{"type": "Share", "meta_path": 5, "file_path": None}, {}])
        api = self.open_app()
        self.assertEqual(api.get_state()["client"]["tasks"], [])
        self.assertEqual(self.saved(), [])


if __name__ == "__main__":
    unittest.main()
