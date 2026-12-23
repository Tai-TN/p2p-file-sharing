"""Kiểm thử chia sẻ cả thư mục trong một .meta.json (việc 7).

Thư mục được nối thành một dãy byte theo thứ tự trong ``info.files`` rồi mới cắt mảnh,
nên một mảnh có thể nằm vắt qua nhiều tệp. Các test dưới đây kiểm tra: tạo meta đúng
và ổn định, đọc/ghi mảnh vắt qua tệp, từ chối đường dẫn nguy hiểm, meta một tệp kiểu
cũ vẫn chạy, và tải cả thư mục qua mạng thật (localhost, có mã hóa).
"""

import copy
import hashlib
import json
import os
import shutil
import socket
import tempfile
import time
import unicodedata
import unittest

from peer.peer_node import PeerNode
from peer.transfer_engine import TransferEngine
from storage import piece_manager as pm_module
from storage.metainfo import create_metainfo, validate_metainfo
from storage.piece_manager import PieceManager
from storage.safe_path import UnsafeMetaError
from tracker.tracker_server import TrackerServer

PIECE = 1024


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def write(path: str, data: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)


def blob(seed: int, size: int) -> bytes:
    """Dữ liệu giả khác nhau theo seed, để mảnh ghi nhầm chỗ là lộ ngay."""
    out = b""
    counter = 0
    while len(out) < size:
        out += hashlib.sha256(f"{seed}-{counter}".encode()).digest()
        counter += 1
    return out[:size]


def tree_digest(root: str) -> dict:
    """{đường dẫn tương đối: sha256} của mọi tệp trong thư mục."""
    result = {}
    for dirpath, _, filenames in os.walk(root):
        for name in filenames:
            full = os.path.join(dirpath, name)
            rel = unicodedata.normalize("NFC", os.path.relpath(full, root).replace(os.sep, "/"))
            with open(full, "rb") as f:
                result[rel] = hashlib.sha256(f.read()).hexdigest()
    return result


class MultiFileStorageTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.src = os.path.join(self.dir, "TaiLieu")
        # 1500 + 0 + 700 + 3000 + 10 byte, mảnh 1024: mảnh 1 vắt qua a.docx, b/empty.txt và b/c.py.
        write(os.path.join(self.src, "a.docx"), blob(1, 1500))
        write(os.path.join(self.src, "b", "empty.txt"), b"")
        write(os.path.join(self.src, "b", "c.py"), blob(2, 700))
        write(os.path.join(self.src, "b", "sâu", "video.mp4"), blob(3, 3000))
        write(os.path.join(self.src, "z.txt"), blob(4, 10))
        write(os.path.join(self.src, "Thumbs.db"), b"rac he thong")

    def _pm(self, path, meta):
        pm = PieceManager(path, meta)
        self.addCleanup(pm.close)
        return pm

    def _copy_all(self, src_pm, dst_pm, order=None):
        for i in (order if order is not None else range(src_pm.num_pieces)):
            data = src_pm.read_piece(i)
            self.assertIsNotNone(data, f"đọc mảnh {i} thất bại")
            self.assertTrue(dst_pm.write_piece(i, data), f"ghi mảnh {i} thất bại")

    # ── Tạo meta ──────────────────────────────────────────────────────── #

    def test_meta_lists_files_in_path_order_and_skips_system_files(self):
        meta = create_metainfo(self.src, piece_length=PIECE)
        info = meta["info"]
        self.assertEqual(info["name"], "TaiLieu")
        self.assertEqual([f["path"] for f in info["files"]],
                         [["a.docx"], ["b", "c.py"], ["b", "empty.txt"],
                          ["b", "sâu", "video.mp4"], ["z.txt"]])
        self.assertEqual(info["file_size"], 1500 + 700 + 0 + 3000 + 10)
        self.assertEqual(len(info["pieces"]), 6)  # 5210 / 1024 làm tròn lên

    def test_piece_hashes_are_computed_over_the_concatenated_stream(self):
        meta = create_metainfo(self.src, piece_length=PIECE)
        stream = blob(1, 1500) + blob(2, 700) + blob(3, 3000) + blob(4, 10)
        expected = [hashlib.sha256(stream[i:i + PIECE]).hexdigest()
                    for i in range(0, len(stream), PIECE)]
        self.assertEqual(meta["info"]["pieces"], expected)

    def test_info_hash_is_stable_and_ignores_unicode_normalization(self):
        h1 = create_metainfo(self.src, piece_length=PIECE)["info_hash"]
        h2 = create_metainfo(self.src, piece_length=PIECE)["info_hash"]
        self.assertEqual(h1, h2)
        # Cùng thư mục nhưng tên tiếng Việt lưu ở dạng NFD (như macOS) vẫn ra cùng info_hash.
        other = os.path.join(self.dir, "copy", "TaiLieu")
        shutil.copytree(self.src, other)
        nfc = os.path.join(other, "b", "sâu")
        os.rename(nfc, os.path.join(other, "b", unicodedata.normalize("NFD", "sâu")))
        self.assertEqual(create_metainfo(other, piece_length=PIECE)["info_hash"], h1)

    def test_empty_folder_is_rejected(self):
        empty = os.path.join(self.dir, "rong")
        os.makedirs(os.path.join(empty, "con"))
        with self.assertRaises(ValueError):
            create_metainfo(empty)

    # ── Đọc / ghi ─────────────────────────────────────────────────────── #

    def test_piece_spanning_three_files_maps_to_correct_segments(self):
        meta = create_metainfo(self.src, piece_length=PIECE)
        pm = self._pm(self.src, meta)
        segments = [(os.path.relpath(s.path, os.path.realpath(self.src)), off, size)
                    for s, off, size in pm._iter_spans(*pm._get_piece_bounds(1))]
        self.assertEqual(segments, [("a.docx", 1024, 476),
                                    (os.path.join("b", "c.py"), 0, 548)])
        segments = [(os.path.relpath(s.path, os.path.realpath(self.src)), off, size)
                    for s, off, size in pm._iter_spans(*pm._get_piece_bounds(2))]
        self.assertEqual(segments, [(os.path.join("b", "c.py"), 548, 152),
                                    (os.path.join("b", "sâu", "video.mp4"), 0, 872)])

    def test_download_folder_out_of_order_rebuilds_identical_tree(self):
        meta = create_metainfo(self.src, piece_length=PIECE)
        seed = self._pm(self.src, meta)
        seed.verify_all_pieces()
        self.assertTrue(seed.is_complete())

        target = os.path.join(self.dir, "down", "TaiLieu")
        leech = self._pm(target, meta)
        self.assertTrue(leech.is_new_file)
        self._copy_all(seed, leech, order=[5, 2, 0, 4, 1, 3])
        self.assertTrue(leech.is_complete())
        leech.close()

        expected = tree_digest(self.src)
        expected.pop("Thumbs.db")
        self.assertEqual(tree_digest(target), expected)
        self.assertTrue(os.path.isfile(os.path.join(target, "b", "empty.txt")))

    def test_corrupted_piece_is_not_written_anywhere(self):
        meta = create_metainfo(self.src, piece_length=PIECE)
        target = os.path.join(self.dir, "down", "TaiLieu")
        leech = self._pm(target, meta)
        _, length = leech._get_piece_bounds(1)
        self.assertFalse(leech.write_piece(1, b"\xff" * length))
        leech.close()
        for name in ("a.docx", os.path.join("b", "c.py")):
            with open(os.path.join(target, name), "rb") as f:
                self.assertNotIn(b"\xff", f.read())

    def test_resume_finds_pieces_already_on_disk(self):
        meta = create_metainfo(self.src, piece_length=PIECE)
        seed = self._pm(self.src, meta)
        seed.verify_all_pieces()
        target = os.path.join(self.dir, "down", "TaiLieu")
        first = self._pm(target, meta)
        self._copy_all(seed, first, order=[0, 1, 2])
        first.close()

        again = self._pm(target, meta)
        self.assertFalse(again.is_new_file)
        again.verify_all_pieces()
        self.assertEqual(again.missing_pieces(), [3, 4, 5])

    def test_many_small_files_keep_open_handles_bounded(self):
        many = os.path.join(self.dir, "NhieuTep")
        for i in range(150):
            write(os.path.join(many, f"d{i % 7}", f"f{i:03}.txt"), blob(i, 37 + i))
        meta = create_metainfo(many, piece_length=PIECE)
        seed = self._pm(many, meta)
        seed.verify_all_pieces()
        target = os.path.join(self.dir, "down", "NhieuTep")
        leech = self._pm(target, meta)
        self._copy_all(seed, leech)
        self.assertLessEqual(len(seed._handles), pm_module.MAX_OPEN_FILES)
        self.assertLessEqual(len(leech._handles), pm_module.MAX_OPEN_FILES)
        leech.close()
        self.assertEqual(tree_digest(target), tree_digest(many))

    def test_seeding_read_only_files(self):
        # Tệp chỉ đọc (như .git/objects) vẫn phải gửi được: bên chia sẻ không cần quyền ghi.
        import stat
        for dirpath, _, filenames in os.walk(self.src):
            for name in filenames:
                os.chmod(os.path.join(dirpath, name), stat.S_IREAD)
        self.addCleanup(lambda: [os.chmod(os.path.join(d, f), stat.S_IREAD | stat.S_IWRITE)
                                 for d, _, fs in os.walk(self.src) for f in fs])
        meta = create_metainfo(self.src, piece_length=PIECE)
        seed = self._pm(self.src, meta)
        seed.verify_all_pieces()
        self.assertTrue(seed.is_complete())
        target = os.path.join(self.dir, "down", "TaiLieu")
        leech = self._pm(target, meta)
        self._copy_all(seed, leech)
        leech.close()
        self.assertTrue(leech.is_complete())

    def test_delete_data_removes_only_meta_files(self):
        meta = create_metainfo(self.src, piece_length=PIECE)
        target = os.path.join(self.dir, "down", "TaiLieu")
        leech = self._pm(target, meta)
        write(os.path.join(target, "b", "cua_toi.txt"), b"tep nguoi dung tu bo vao")
        leech.delete_data()
        self.assertTrue(os.path.isfile(os.path.join(target, "b", "cua_toi.txt")))
        self.assertFalse(os.path.exists(os.path.join(target, "a.docx")))
        self.assertFalse(os.path.exists(os.path.join(target, "b", "sâu")))

    # ── Meta kiểu cũ ──────────────────────────────────────────────────── #

    def test_single_file_meta_keeps_old_format_and_info_hash(self):
        path = os.path.join(self.src, "a.docx")
        meta = create_metainfo(path, piece_length=PIECE)
        info = meta["info"]
        self.assertNotIn("files", info)
        self.assertEqual(sorted(info), ["file_size", "name", "piece_length", "pieces"])
        old_formula = hashlib.sha256(json.dumps(info, sort_keys=True).encode("utf-8")).hexdigest()
        self.assertEqual(meta["info_hash"], old_formula)

        seed = self._pm(path, meta)
        seed.verify_all_pieces()
        target = os.path.join(self.dir, "down", "a.docx")
        leech = self._pm(target, meta)
        self._copy_all(seed, leech)
        leech.close()
        with open(target, "rb") as f:
            self.assertEqual(f.read(), blob(1, 1500))


class UnsafeMetaTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        src = os.path.join(self.dir, "src", "Goc")
        write(os.path.join(src, "x.txt"), b"abc")
        self.meta = create_metainfo(src, piece_length=PIECE)
        self.download_dir = os.path.join(self.dir, "down")
        os.makedirs(self.download_dir)

    def _meta_with(self, files=None, name=None):
        meta = copy.deepcopy(self.meta)
        if files is not None:
            meta["info"]["files"] = files
            meta["info"]["file_size"] = sum(f["length"] for f in files if isinstance(f.get("length"), int))
            meta["info"]["pieces"] = ["0" * 64] * ((meta["info"]["file_size"] + PIECE - 1) // PIECE)
        if name is not None:
            meta["info"]["name"] = name
        return meta

    def assert_rejected(self, meta):
        with self.assertRaises(UnsafeMetaError):
            PieceManager(os.path.join(self.download_dir, "Goc"), meta)
        # Không tạo bất kỳ tệp hay thư mục nào, kể cả bên ngoài thư mục tải về.
        self.assertEqual(os.listdir(self.download_dir), [])
        self.assertEqual(sorted(os.listdir(self.dir)), ["down", "src"])

    def test_dangerous_paths_are_rejected(self):
        bad_paths = [
            ["..", "thoat.txt"],
            ["a", "..", "..", "thoat.txt"],
            ["."],
            [""],
            ["a/../../thoat.txt"],
            ["a\\..\\thoat.txt"],
            ["C:", "Windows", "x.dll"],
            ["/etc", "passwd"],
            ["CON"],
            ["nul.txt"],
            ["com1.log"],
            ["ten:stream"],
            ["dau?hoi"],
            ["ket_thuc_bang_cham."],
            ["ket_thuc_bang_cach "],
            ["dieu\x01khien"],
            ["sau"] * 40,
            ["x" * 300],
        ]
        for parts in bad_paths:
            with self.subTest(path=parts):
                self.assert_rejected(self._meta_with(files=[{"path": parts, "length": 3}]))

    def test_dangerous_names_are_rejected(self):
        for name in ["..", "", "a/b", "CON", "C:"]:
            with self.subTest(name=name):
                self.assert_rejected(self._meta_with(name=name))

    def test_case_insensitive_duplicates_and_file_dir_clash_are_rejected(self):
        self.assert_rejected(self._meta_with(files=[{"path": ["a.txt"], "length": 1},
                                                    {"path": ["A.TXT"], "length": 1}]))
        self.assert_rejected(self._meta_with(files=[{"path": ["a"], "length": 1},
                                                    {"path": ["a", "b"], "length": 1}]))

    def test_inconsistent_sizes_are_rejected(self):
        meta = copy.deepcopy(self.meta)
        meta["info"]["file_size"] += 1
        self.assert_rejected(meta)
        meta = self._meta_with(files=[{"path": ["a"], "length": -5}])
        self.assert_rejected(meta)

    def test_valid_meta_passes(self):
        validate_metainfo(self.meta)


class FolderDownloadEndToEndTest(unittest.TestCase):
    """Tải cả thư mục qua mạng thật trên localhost (tracker + kênh mã hóa)."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.src = os.path.join(self.dir, "BaoCaoPBL4")
        write(os.path.join(self.src, "bao_cao.docx"), blob(10, 300_000))
        write(os.path.join(self.src, "code", "main.py"), blob(11, 150_000))
        write(os.path.join(self.src, "code", "rỗng.txt"), b"")
        write(os.path.join(self.src, "hình", "sơ đồ.png"), blob(12, 450_000))

        self.tracker_port = free_port()
        self.tracker = TrackerServer(host="127.0.0.1", port=self.tracker_port, peer_timeout=10.0)
        self.tracker.start()
        self.addCleanup(self.tracker.stop)
        time.sleep(0.1)

        self.meta = create_metainfo(self.src, piece_length=256 * 1024,
                                    tracker_url=f"127.0.0.1:{self.tracker_port}")
        self.seed_pm = PieceManager(self.src, self.meta)
        self.addCleanup(self.seed_pm.close)
        self.seed_pm.verify_all_pieces()
        self.seed_port = free_port()
        self.seeder = PeerNode("seeder", "127.0.0.1", self.seed_port, self.seed_pm)
        self.seeder.start_listening()
        self.addCleanup(self.seeder.stop)

    def test_download_folder_tcp(self):
        seed_engine = TransferEngine("seeder", "127.0.0.1", self.tracker_port,
                                     self.seed_port, self.seed_pm)
        seed_engine._announce_to_tracker(event="started")
        self.addCleanup(seed_engine.stop)

        target = os.path.join(self.dir, "Downloads", "BaoCaoPBL4")
        pm = PieceManager(target, self.meta)
        self.addCleanup(pm.close)
        port = free_port()
        node = PeerNode("leecher", "127.0.0.1", port, pm)
        node.start_listening()
        self.addCleanup(node.stop)
        engine = TransferEngine("leecher", "127.0.0.1", self.tracker_port, port, pm,
                                max_workers=2, transport="tcp")
        self.addCleanup(engine.stop)

        self.assertTrue(engine.start_download(peer_node=node))
        pm.close()
        self.assertEqual(tree_digest(target), tree_digest(self.src))


class ClientFolderShareTest(unittest.TestCase):
    """Chia sẻ và tải thư mục qua P2PClient, đúng đường mà app dùng."""

    def setUp(self):
        from peer.client import P2PClient
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.src = os.path.join(self.dir, "Chia se", "DuAn")
        write(os.path.join(self.src, "readme.md"), blob(20, 5_000))
        write(os.path.join(self.src, "src", "app.py"), blob(21, 700_000))
        write(os.path.join(self.src, "src", "lib", "util.py"), blob(22, 90_000))

        self.tracker_port = free_port()
        self.tracker = TrackerServer(host="127.0.0.1", port=self.tracker_port, peer_timeout=10.0)
        self.tracker.start()
        self.addCleanup(self.tracker.stop)
        time.sleep(0.1)

        self.clients = []
        for name in ("folder_seed", "folder_leech"):
            c = P2PClient(peer_id=name, listen_port=free_port(),
                          tracker_host="127.0.0.1", tracker_port=self.tracker_port)
            c.my_ip = "127.0.0.1"
            c.start()
            self.addCleanup(c.stop)
            self.clients.append(c)

    def test_share_folder_preview_and_download(self):
        seeder, leecher = self.clients
        meta_path = os.path.join(self.dir, "meta", "DuAn.meta.json")
        info_hash = seeder.share_file(self.src, meta_path)

        seed_item = next(t for t in seeder.snapshot()["tasks"] if t["info_hash"] == info_hash)
        self.assertTrue(seed_item["is_folder"])
        self.assertEqual(seed_item["file_count"], 3)

        down_dir = os.path.join(self.dir, "Downloads")
        preview = leecher.preview_meta(meta_path, down_dir)
        self.assertTrue(preview["is_folder"])
        self.assertEqual(preview["file_count"], 3)
        self.assertEqual(preview["target_path"], os.path.join(down_dir, "DuAn"))

        leecher.download_file(meta_path, down_dir)
        deadline = time.time() + 30
        while time.time() < deadline:
            item = next(t for t in leecher.snapshot()["tasks"] if t["info_hash"] == info_hash)
            if item["progress"] >= 100:
                break
            time.sleep(0.2)
        self.assertEqual(item["progress"], 100)
        leecher.remove_task(info_hash)
        self.assertEqual(tree_digest(os.path.join(down_dir, "DuAn")), tree_digest(self.src))

    def test_preview_rejects_malicious_meta(self):
        _, leecher = self.clients
        meta = create_metainfo(self.src, piece_length=PIECE)
        meta["info"]["files"][0]["path"] = ["..", "..", "thoat.txt"]
        bad = os.path.join(self.dir, "bad.meta.json")
        with open(bad, "w", encoding="utf-8") as f:
            json.dump(meta, f)
        with self.assertRaises(UnsafeMetaError):
            leecher.preview_meta(bad, os.path.join(self.dir, "Downloads"))
        with self.assertRaises(UnsafeMetaError):
            leecher.download_file(bad, os.path.join(self.dir, "Downloads"))
        self.assertFalse(os.path.exists(os.path.join(self.dir, "thoat.txt")))


class AppShareFolderTest(unittest.TestCase):
    """Nút "Chọn thư mục" của app gọi PeerApi.share(<thư mục>)."""

    def setUp(self):
        from app.config import AppConfig
        from app.log_buffer import LogBuffer
        from app.peer_api import PeerApi
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.tracker_port = free_port()
        self.tracker = TrackerServer(host="127.0.0.1", port=self.tracker_port, peer_timeout=10.0)
        self.tracker.start()
        self.addCleanup(self.tracker.stop)
        time.sleep(0.1)

        cfg = AppConfig(os.path.join(self.dir, "data"))
        cfg.values.update(tracker_host="127.0.0.1", tracker_port=self.tracker_port,
                          listen_port=free_port(), auto_resume=False)
        self.api = PeerApi(cfg, LogBuffer())
        self.api._client.my_ip = "127.0.0.1"
        self.api._start()
        self.addCleanup(self.api._client.stop)

    def test_share_folder_job_reports_count_and_finishes(self):
        src = os.path.join(self.dir, "ThuMuc")
        write(os.path.join(src, "a.txt"), blob(30, 2000))
        write(os.path.join(src, "thu_muc_con", "b.txt"), blob(31, 3000))
        r = self.api.share(src)
        self.assertTrue(r["ok"], r)
        deadline = time.time() + 15
        while time.time() < deadline:
            job = self.api._jobs[r["job_id"]]
            if job["state"] != "running":
                break
            time.sleep(0.1)
        self.assertEqual(job["state"], "done", job.get("error"))
        self.assertTrue(job["is_folder"])
        self.assertEqual(job["file_count"], 2)
        self.assertEqual(job["size"], 5000)
        self.assertTrue(job["meta_path"].endswith("ThuMuc.meta.json"))

    def _wait_job(self, job_id):
        deadline = time.time() + 15
        while time.time() < deadline and self.api._jobs[job_id]["state"] == "running":
            time.sleep(0.1)
        return self.api._jobs[job_id]

    def test_share_folder_with_reserved_windows_name_reports_clear_error(self):
        src = os.path.join(self.dir, "TuLinux")
        write(os.path.join(src, "con", "b.txt"), blob(32, 100))  # Linux tạo được, Windows thì không
        r = self.api.share(src)
        self.assertTrue(r["ok"], r)
        job = self._wait_job(r["job_id"])
        self.assertEqual(job["state"], "error")
        self.assertIn("con", job["error"])
        self.assertIn("dành riêng", job["error"])

    def test_share_rejects_empty_folder(self):
        empty = os.path.join(self.dir, "Rong")
        os.makedirs(os.path.join(empty, "con"))
        r = self.api.share(empty)
        self.assertFalse(r["ok"])


if __name__ == "__main__":
    unittest.main()
