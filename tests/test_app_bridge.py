"""Kiểm thử phần cầu nối của app: cấu hình, bộ gom nhật ký, danh sách chặn và stats của Tracker."""
import hashlib
import json
import os
import shutil
import socket
import tempfile
import time
import unittest
from unittest.mock import patch

from app.config import AppConfig
from app.log_buffer import LogBuffer, TeeStream, classify
from app.peer_api import PeerApi
from app.tracker_api import TrackerApi
from nat.signaling import TrackerSignalChannel
from nat.stun_client import NATInfo, NATType


class AppConfigTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="p2p_cfg_")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_first_run_fills_defaults_and_persists(self):
        cfg = AppConfig(self.tmp)
        self.assertTrue(cfg["peer_name"].startswith("peer_"))
        self.assertEqual(cfg["download_dir"], os.path.join(self.tmp, "downloads"))
        again = AppConfig(self.tmp)
        self.assertEqual(again["peer_name"], cfg["peer_name"])

    def test_update_validates_and_reports_restart(self):
        cfg = AppConfig(self.tmp)
        with self.assertRaises(ValueError) as ctx:
            cfg.update({"max_workers": 99})
        self.assertIn("Số luồng tải song song", str(ctx.exception))
        with self.assertRaises(ValueError):
            cfg.update({"peer_name": "co khoang trang"})
        self.assertFalse(cfg.update({"auto_resume": False}))
        self.assertTrue(cfg.update({"listen_port": "6999"}))
        self.assertEqual(AppConfig(self.tmp)["listen_port"], 6999)

    def test_encryption_stays_on_until_the_user_turns_it_off(self):
        cfg = AppConfig(self.tmp)
        self.assertIs(PeerApi(cfg, LogBuffer())._client.encrypt, True)
        self.assertTrue(cfg.update({"encrypt": False}))  # cần khởi động lại app
        self.assertIs(PeerApi(AppConfig(self.tmp), LogBuffer())._client.encrypt, False)

    def test_tasks_roundtrip(self):
        cfg = AppConfig(self.tmp)
        tasks = [{"type": "Share", "meta_path": "a.meta.json", "file_path": "a", "paused": False}]
        cfg.save_tasks(tasks)
        self.assertEqual(cfg.load_tasks(), tasks)

    def test_default_tracker_host_is_this_machine(self):
        cfg = AppConfig(self.tmp)
        self.assertEqual(cfg["tracker_host"], "127.0.0.1")

        # Cấu hình lưu IP các VPS đã xóa tự chuyển về mặc định; IP tùy chọn của người dùng giữ nguyên.
        for old_host in ("32.236.238.77", "54.206.125.121"):
            with open(os.path.join(self.tmp, "config.json"), "w", encoding="utf-8") as f:
                json.dump({"tracker_host": old_host}, f)
            self.assertEqual(AppConfig(self.tmp)["tracker_host"], "127.0.0.1")

        with open(os.path.join(self.tmp, "config.json"), "w", encoding="utf-8") as f:
            json.dump({"tracker_host": "192.168.1.99"}, f)
        self.assertEqual(AppConfig(self.tmp)["tracker_host"], "192.168.1.99")

    def test_upload_limit_kbps_validation_and_live_apply(self):
        cfg = AppConfig(self.tmp)
        self.assertEqual(cfg["upload_limit_kbps"], 0)
        with self.assertRaises(ValueError):
            cfg.update({"upload_limit_kbps": -1})
        with self.assertRaises(ValueError):
            cfg.update({"upload_limit_kbps": 64})  # dưới mức sàn 128 KB/s
        with self.assertRaises(ValueError):
            cfg.update({"upload_limit_kbps": 1_000_001})

        api = PeerApi(cfg, LogBuffer())
        self.assertIsNone(api._client.node.upload_rate_limit)
        res = api.save_settings({"upload_limit_kbps": 256})
        self.assertTrue(res["ok"])
        self.assertFalse(res["needs_restart"])
        self.assertEqual(api._client.node.upload_rate_limit, 256 * 1024.0)

        res2 = api.save_settings({"upload_limit_kbps": 0})
        self.assertTrue(res2["ok"])
        self.assertIsNone(api._client.node.upload_rate_limit)


class LogBufferTest(unittest.TestCase):
    def test_classify(self):
        self.assertEqual(classify("[Storage Error] Lỗi đọc piece 3"), "ERROR")
        self.assertEqual(classify("Peer x gửi sai dữ liệu (lần 1/4)"), "WARN")
        self.assertEqual(classify("Piece 5 ✓ ← peer_a"), "OK")
        self.assertEqual(classify("Đang Seed: a.bin"), "INFO")

    def test_tee_splits_lines_and_since(self):
        buf = LogBuffer()
        tee = TeeStream(None, buf)
        tee.write("dòng 1\ndòng ")
        tee.write("2\n")
        lines = buf.since(0)
        self.assertEqual([l["text"] for l in lines], ["dòng 1", "dòng 2"])
        self.assertEqual(buf.since(lines[0]["id"])[0]["text"], "dòng 2")


class ShareJobTest(unittest.TestCase):
    def test_too_large_file_shows_the_real_reason(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = os.path.join(tmp, "big.bin")
            with open(source, "wb") as f:
                f.truncate(256 * 1024 + 1)  # 2 mảnh
            api = PeerApi(AppConfig(tmp), LogBuffer())
            with patch("storage.metainfo.MAX_PIECES", 1):
                self.assertTrue(api.share(source)["ok"])
                deadline = time.time() + 5
                while api.get_state()["jobs"][0]["state"] == "running" and time.time() < deadline:
                    time.sleep(0.02)
            job = api.get_state()["jobs"][0]
            self.assertEqual(job["state"], "error")
            self.assertIn("quá lớn", job["error"])


class PeerApiExtrasTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="p2p_papi_")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_check_nat_updates_client_and_preserves_active_port(self):
        cfg = AppConfig(self.tmp)
        api = PeerApi(cfg, LogBuffer())
        # 1. Đã có ánh xạ cổng UDP đang mở sẵn (6881), chỉ chưa rõ loại NAT.
        api._client.nat_info = NATInfo("116.110.166.194", 6881, "192.168.1.13", 6881, NATType.UNKNOWN)
        detected = NATInfo("116.110.166.194", 54321, "192.168.1.13", 54321, NATType.FULL_CONE)
        with patch("peer.client.STUNClient.get_nat_info", return_value=detected):
            res = api.check_nat()
        self.assertTrue(res["ok"])
        self.assertEqual(res["nat_info"]["nat_type"], "full_cone")
        self.assertTrue(res["nat_info"]["can_hole_punch"])
        # Không ghi đè public_port đang hoạt động của HolePunchManager bằng cổng tạm.
        self.assertEqual(api._client.nat_info.public_port, 6881)
        self.assertEqual(api._client.nat_info.nat_type, NATType.FULL_CONE)

        # 2. Lỗi STUN tạm thời (BLOCKED) không được ghi đè nat_info đang hoạt động tốt.
        blocked = NATInfo("", 0, "192.168.1.13", 54322, NATType.BLOCKED)
        with patch("peer.client.STUNClient.get_nat_info", return_value=blocked):
            res_blocked = api.check_nat()
        self.assertTrue(res_blocked["ok"])
        self.assertEqual(res_blocked["nat_info"]["nat_type"], "blocked")
        self.assertEqual(api._client.nat_info.nat_type, NATType.FULL_CONE)

        # 3. Khi đổi mạng (IP mới khác IP cũ), UI hiện IP mới nhưng không ghép sai với cổng cũ.
        moved = NATInfo("115.76.54.203", 54323, "192.168.2.5", 54323, NATType.RESTRICTED_CONE)
        with patch("peer.client.STUNClient.get_nat_info", return_value=moved):
            res_moved = api.check_nat()
        self.assertEqual(res_moved["nat_info"]["public_ip"], "115.76.54.203")
        self.assertEqual(api._client.snapshot()["nat_info"]["public_ip"], "115.76.54.203")
        self.assertEqual(api._client.nat_info.public_ip, "116.110.166.194")

        # 4. Khi nat_info ban đầu là None, check_nat không gán cổng 0 vào self.nat_info.
        api2 = PeerApi(AppConfig(self.tmp), LogBuffer())
        self.assertIsNone(api2._client.nat_info)
        with patch("peer.client.STUNClient.get_nat_info", return_value=detected):
            res_none = api2.check_nat()
        self.assertTrue(res_none["ok"])
        self.assertIsNone(api2._client.nat_info)
        self.assertEqual(api2._client.snapshot()["nat_info"]["nat_type"], "full_cone")

    def test_export_logs_writes_formatted_file(self):
        buf = LogBuffer()
        buf.add("Khởi động thành công")
        buf.add("[Storage Error] Lỗi đọc mảnh")
        api = PeerApi(AppConfig(self.tmp), buf)
        out_path = os.path.join(self.tmp, "exported.log")
        res = api.export_logs(dest_path=out_path)
        self.assertTrue(res["ok"])
        self.assertEqual(res["count"], 2)
        self.assertEqual(res["path"], os.path.abspath(out_path))
        with open(out_path, "r", encoding="utf-8") as f:
            content = f.read()
        self.assertIn("[OK] Khởi động thành công", content)
        self.assertIn("[ERROR] [Storage Error] Lỗi đọc mảnh", content)

    def test_verify_integrity_single_file_corrupted_and_folder(self):
        cfg = AppConfig(self.tmp)
        cfg.update({"tracker_host": "127.0.0.1", "tracker_port": 1})
        api = PeerApi(cfg, LogBuffer())
        self.addCleanup(api._client.stop)

        # Kiểm tra file đơn hợp lệ rồi làm hỏng 1 byte trên đĩa.
        single_path = os.path.join(self.tmp, "sample.bin")
        raw = b"Hello P2P SHA256!" * 1024
        with open(single_path, "wb") as f:
            f.write(raw)
        meta_path = os.path.join(self.tmp, "sample.bin.meta.json")
        with patch("peer.transfer_engine.TransferEngine.start_announcing"):
            info_hash = api._client.share_file(single_path, meta_path)

        ok_res = api.verify_integrity(info_hash)
        self.assertTrue(ok_res["ok"])
        self.assertTrue(ok_res["intact"])
        self.assertEqual(ok_res["verified_pieces"], ok_res["num_pieces"])
        self.assertEqual(ok_res["file_sha256"], hashlib.sha256(raw).hexdigest())
        self.assertFalse(ok_res["is_folder"])

        # Sửa 1 byte trên đĩa → phải phát hiện mảnh hỏng.
        with open(single_path, "r+b") as f:
            f.seek(0)
            f.write(b"\x00")
        bad_res = api.verify_integrity(info_hash)
        self.assertTrue(bad_res["ok"])
        self.assertFalse(bad_res["intact"])
        self.assertIn(0, bad_res["corrupted_pieces"])

        # Kiểm tra thư mục nhiều file không bị lỗi khi mở đường dẫn thư mục.
        folder = os.path.join(self.tmp, "album")
        os.makedirs(folder)
        with open(os.path.join(folder, "a.txt"), "wb") as f:
            f.write(b"file-a-data")
        with open(os.path.join(folder, "b.txt"), "wb") as f:
            f.write(b"file-b-data")
        folder_meta = os.path.join(self.tmp, "album.meta.json")
        with patch("peer.transfer_engine.TransferEngine.start_announcing"):
            folder_hash = api._client.share_file(folder, folder_meta)

        folder_res = api.verify_integrity(folder_hash)
        self.assertTrue(folder_res["ok"])
        self.assertTrue(folder_res["intact"])
        self.assertTrue(folder_res["is_folder"])
        self.assertIsNone(folder_res["file_sha256"])

        # Kiểm tra file đang tạm dừng tải dở (chỉ có 1/2 mảnh): không báo là "hỏng".
        partial_src = os.path.join(self.tmp, "partial_src.bin")
        with open(partial_src, "wb") as f:
            f.write(os.urandom(256 * 1024 + 512))  # 2 mảnh
        from storage.metainfo import create_metainfo, save_metainfo
        partial_meta_path = os.path.join(self.tmp, "partial_src.bin.meta.json")
        save_metainfo(create_metainfo(partial_src, tracker_url="127.0.0.1:1"), partial_meta_path)
        dl_dir = os.path.join(self.tmp, "dl_partial")
        partial_hash = api._client.download_file(partial_meta_path, dl_dir, start_paused=True)
        with open(partial_src, "rb") as f:
            first_piece = f.read(256 * 1024)
        self.assertTrue(api._client._tasks[partial_hash]["pm"].write_piece(0, first_piece))
        partial_res = api.verify_integrity(partial_hash)
        self.assertTrue(partial_res["ok"])
        self.assertFalse(partial_res["intact"])
        self.assertEqual(partial_res["verified_pieces"], 1)
        self.assertEqual(partial_res["missing_count"], 1)
        self.assertEqual(partial_res["corrupted_count"], 0)
        self.assertIsNone(partial_res["file_sha256"])

        # info_hash không tồn tại trả lỗi sạch.
        self.assertFalse(api.verify_integrity("0" * 64)["ok"])


class TrackerApiTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="p2p_tapi_")
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_blocklist_survives_restart(self):
        api = TrackerApi(self.tmp, LogBuffer(), host="127.0.0.1", port=self.port)
        self.assertTrue(api.start_server()["ok"])
        api._server.state.register_peer("h", "peer_bad", "10.0.0.9", 6881)
        self.assertTrue(api.block_peer("peer_bad", "10.0.0.9")["ok"])
        self.assertEqual(api.get_state()["state"]["swarms"], [])
        api._shutdown()

        with open(os.path.join(self.tmp, "tracker_blocklist.json"), encoding="utf-8") as f:
            self.assertEqual(json.load(f), {"peer_ids": ["peer_bad"], "ips": ["10.0.0.9"]})

        api2 = TrackerApi(self.tmp, LogBuffer(), host="127.0.0.1", port=self.port)
        self.assertTrue(api2._server.state.is_blocked("peer_bad"))
        self.assertTrue(api2.unblock("peer_bad", "")["ok"])
        self.assertFalse(api2.unblock("peer_bad", "")["ok"])

    def test_start_server_rejects_bad_port(self):
        api = TrackerApi(self.tmp, LogBuffer(), host="127.0.0.1", port=self.port)
        self.assertFalse(api.start_server("abc")["ok"])
        self.assertFalse(api.start_server(70000)["ok"])

    def test_get_state_includes_collector_stats(self):
        api = TrackerApi(self.tmp, LogBuffer(), host="127.0.0.1", port=self.port)
        # get_state() phải an toàn ngay cả trước khi start_server() và sau khi stop_server().
        before = api.get_state()
        self.assertFalse(before["running"])
        self.assertEqual(before["stats"]["signal_count"], 0)
        self.assertTrue(api.start_server()["ok"])
        self.addCleanup(api._shutdown)
        hx = "cd" * 32
        api._server.state.register_peer(hx, "peer_sig", "192.168.1.5", 6881, left=0, name="clip.mp4")
        channel = TrackerSignalChannel(
            "127.0.0.1", self.port, "peer_sig", "116.110.1.2", 41000, 6881,
            candidates=[
                {"ip": "192.168.1.5", "port": 6881, "type": "host"},
                {"ip": "116.110.1.2", "port": 41000, "type": "srflx"},
                {"ip": "116.110.1.2", "port": 41001, "type": "srflx"},
            ],
        )
        self.addCleanup(channel.stop)
        self.assertTrue(channel.start())

        st = api.get_state()
        self.assertIn("stats", st)
        stats = st["stats"]
        self.assertEqual(stats["signal_count"], 1)
        self.assertIn("relay", stats)
        self.assertEqual(stats["relay"]["sessions"], [])
        self.assertGreater(stats["relay"]["max_sessions"], 0)
        peer_row = next(p for p in stats["peers"] if p["peer_id"] == "peer_sig")
        self.assertEqual(peer_row["public_ip"], "116.110.1.2")
        self.assertEqual(peer_row["nat"], "symmetric")
        self.assertIsNotNone(peer_row["signal_seconds"])
        self.assertEqual(peer_row["relay_bytes"], 0)


if __name__ == "__main__":
    unittest.main()
