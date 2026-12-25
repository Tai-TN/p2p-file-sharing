"""Kiểm thử việc 8: PEX (8A) và tracker dự phòng (8B).

Ca chạy thật trên localhost:
  * Tracker sập giữa chừng: peer C chỉ biết B, hỏi PEX từ B nên biết thêm seeder A và
    tải xong mà không cần tracker.
  * Hai tracker, tracker chính sập trước khi tải: ANNOUNCE qua tracker dự phòng, tải xong.
  * Relay mở qua tracker dự phòng khi tracker chính đã sập.
"""

import json
import os
import shutil
import socket
import tempfile
import time
import unittest
from unittest import mock

from peer import pex as pex_module
from peer import tracker_pool as pool_module
from peer.client import P2PClient
from peer.connection import PeerConnection
from peer.peer_node import PeerNode
from peer.pex import MAX_PEX_PEERS, PexManager, clean_peer
from peer.tracker_pool import (TrackerPool, merge_trackers, parse_tracker,
                               parse_tracker_list, trackers_from_meta, trackers_listed_in_meta)
from peer.transfer_engine import TransferEngine
from storage.metainfo import create_metainfo, save_metainfo
from storage.piece_manager import PieceManager
from tracker.tracker_server import TrackerServer


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_tracker():
    port = free_port()
    tracker = TrackerServer(host="127.0.0.1", port=port, peer_timeout=30.0)
    tracker.start()
    time.sleep(0.1)
    return tracker, port


def wait_until(check, timeout=30.0, step=0.2):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if check():
            return True
        time.sleep(step)
    return check()


# ── Đơn vị: danh sách tracker ─────────────────────────────────────────── #

class TrackerListTest(unittest.TestCase):
    def test_parse_and_merge(self):
        self.assertEqual(parse_tracker(" 54.206.125.121:8000 "), ("54.206.125.121", 8000))
        self.assertEqual(parse_tracker_list("a:1, b:2;\nA:1"), [("a", 1), ("b", 2)])
        self.assertEqual(parse_tracker_list(""), [])
        for bad in ["abc", "a:", ":80", "a:0", "a:70000", "a:x"]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_tracker(bad)
        many = [(f"h{i}", 8000) for i in range(10)]
        self.assertEqual(len(merge_trackers(many)), pool_module.MAX_TRACKERS)

    def test_trackers_from_meta_prefers_list_then_old_field_and_skips_garbage(self):
        meta = {"tracker": "c:3", "trackers": ["a:1", "rác", 5, "b:2"]}
        self.assertEqual(trackers_from_meta(meta), [("a", 1), ("b", 2), ("c", 3)])
        self.assertEqual(trackers_from_meta({"tracker": "x:9"}), [("x", 9)])
        self.assertEqual(trackers_from_meta({}), [])

    def test_learning_only_uses_new_trackers_list(self):
        meta = {"tracker": "cu:1", "trackers": ["a:1", "b:2", "hong"]}
        self.assertEqual(trackers_listed_in_meta(meta), [("a", 1), ("b", 2)])
        self.assertEqual(trackers_listed_in_meta({"tracker": "cu:1"}), [])

    def test_trackers_for_prefers_alive_trackers_that_returned_the_peer(self):
        pool = TrackerPool([("t1", 1), ("t2", 2), ("t3", 3)])
        pool.remember_peers(("t3", 3), [{"peer_id": "B"}])
        self.assertEqual(pool.trackers_for("B"), [("t3", 3), ("t1", 1), ("t2", 2)])
        pool.record_fail(("t3", 3))   # lần đầu thử đã lỗi → coi là sập
        self.assertEqual(pool.trackers_for("B"), [("t1", 1), ("t2", 2), ("t3", 3)])

    def test_request_all_tolerates_one_dead_tracker_and_skips_it_until_retry(self):
        pool = TrackerPool([("ok", 1), ("dead", 2)])
        calls = []

        def fn(tracker):
            calls.append(tracker)
            if tracker[0] == "dead":
                raise ConnectionError("refused")
            return ["peers"]

        self.assertEqual(pool.request_all(fn), {("ok", 1): ["peers"]})
        self.assertEqual(pool.any_ok(), True)
        self.assertFalse(pool.is_alive(("dead", 2)))
        calls.clear()
        pool.request_all(fn)
        self.assertEqual(calls, [("ok", 1)])      # tracker chết bị bỏ qua, không làm chậm lượt này
        with mock.patch.object(pool_module, "RETRY_DEAD_AFTER", 0.0):
            calls.clear()
            pool.request_all(fn)
        self.assertIn(("dead", 2), calls)          # tới hạn thì thử lại

    def test_request_all_raises_when_every_tracker_fails(self):
        pool = TrackerPool([("a", 1), ("b", 2)])
        with self.assertRaises(ConnectionError):
            pool.request_all(lambda t: (_ for _ in ()).throw(OSError("down")))
        self.assertEqual(pool.any_ok(), False)

    def test_config_accepts_empty_or_valid_backup_trackers(self):
        from app.config import AppConfig
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, True)
        cfg = AppConfig(tmp)
        self.assertEqual(cfg.validate({"backup_trackers": ""}), {"backup_trackers": ""})
        self.assertEqual(cfg.validate({"backup_trackers": "a:1 ;b:2"}),
                         {"backup_trackers": "a:1, b:2"})
        with self.assertRaises(ValueError):
            cfg.validate({"backup_trackers": "khong-co-cong"})


# ── Đơn vị: PEX ───────────────────────────────────────────────────────── #

def peer(i, ip="10.0.0.1", port=6881):
    return {"peer_id": f"p{i}", "ip": ip, "port": port}


class PexManagerTest(unittest.TestCase):
    def test_clean_peer_rejects_bad_addresses(self):
        self.assertIsNotNone(clean_peer(peer(1)))
        for bad in [peer(1, ip="0.0.0.0"), peer(1, ip="224.0.0.1"), peer(1, ip="255.255.255.255"),
                    peer(1, port=0), peer(1, port=70000), peer(1, ip="ten.mien"),
                    {"peer_id": "", "ip": "10.0.0.1", "port": 1}, {"peer_id": "x" * 65, "ip": "1.1.1.1", "port": 1},
                    {"ip": "10.0.0.1", "port": 1}, "khong-phai-dict", {**peer(1), "port": True}]:
            with self.subTest(bad=bad):
                self.assertIsNone(clean_peer(bad))

    def test_oversized_message_is_dropped_entirely(self):
        pex = PexManager("me")
        self.assertEqual(pex.add_from_pex([peer(i) for i in range(MAX_PEX_PEERS + 1)]), 0)
        self.assertEqual(pex.add_from_pex([peer(i) for i in range(MAX_PEX_PEERS)]), MAX_PEX_PEERS)
        self.assertEqual(pex.add_from_pex("khong-phai-list"), 0)

    def test_learned_total_is_capped(self):
        pex = PexManager("me")
        with mock.patch.object(pex_module, "MAX_LEARNED", 60):
            pex.add_from_pex([peer(i) for i in range(50)])
            pex.add_from_pex([peer(i) for i in range(50, 100)])
        self.assertEqual(len(pex.known_peers()), 60)

    def test_only_verified_peers_are_forwarded(self):
        pex = PexManager("me")
        pex.add_from_tracker([peer(1)])
        pex.add_from_pex([peer(2), {"peer_id": "me", "ip": "10.0.0.9", "port": 1}])
        self.assertEqual([p["peer_id"] for p in pex.peers_to_share()], ["p1"])
        pex.mark_connected("p2")
        self.assertEqual(sorted(p["peer_id"] for p in pex.peers_to_share()), ["p1", "p2"])
        self.assertEqual([p["peer_id"] for p in pex.peers_to_share(exclude="p1")], ["p2"])
        self.assertNotIn("me", [p["peer_id"] for p in pex.known_peers()])

    def test_pex_cannot_overwrite_tracker_address(self):
        pex = PexManager("me")
        pex.add_from_tracker([peer(1, ip="10.0.0.1")])
        pex.add_from_pex([peer(1, ip="6.6.6.6")])
        self.assertEqual(pex.known_peers()[0]["ip"], "10.0.0.1")

    def test_unreachable_learned_peer_is_forgotten(self):
        pex = PexManager("me")
        pex.add_from_pex([peer(1)])
        for _ in range(pex_module.MAX_CONNECT_FAILS):
            pex.mark_failed("p1")
        self.assertEqual(pex.known_peers(), [])

    def test_rate_limits(self):
        pex = PexManager("me")
        self.assertTrue(pex.allow_request_from("B"))
        self.assertFalse(pex.allow_request_from("B"))
        self.assertTrue(pex.allow_request_from("C"))
        self.assertTrue(pex.due_for_exchange("B"))
        self.assertFalse(pex.due_for_exchange("B"))


# ── Chạy thật trên localhost ──────────────────────────────────────────── #

class _SwarmCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.src = os.path.join(self.dir, "nguon.bin")
        with open(self.src, "wb") as f:
            f.write(os.urandom(6 * 64 * 1024 + 123))

    def make_meta(self, tracker_port):
        return create_metainfo(self.src, piece_length=64 * 1024,
                               tracker_url=f"127.0.0.1:{tracker_port}")

    def node(self, name, pm):
        n = PeerNode(name, "127.0.0.1", free_port(), pm)
        n.start_listening()
        self.addCleanup(n.stop)
        return n

    def engine(self, name, pm, node, trackers, **kw):
        host, port = trackers[0]
        e = TransferEngine(name, host, port, node.port, pm, my_ip="127.0.0.1",
                           trackers=trackers, **kw)
        self.addCleanup(e.stop)
        return e


class PexWhenTrackerDiesTest(_SwarmCase):
    def test_peer_finds_seeder_through_pex_after_tracker_dies(self):
        tracker, tport = start_tracker()
        stopped = []
        self.addCleanup(lambda: stopped or tracker.stop())
        meta = self.make_meta(tport)
        trackers = [("127.0.0.1", tport)]

        # A: seeder, đăng ký với tracker.
        pm_a = PieceManager(self.src, meta)
        self.addCleanup(pm_a.close)
        pm_a.verify_all_pieces()
        node_a = self.node("A", pm_a)
        self.engine("A", pm_a, node_a, trackers).start_announcing(peer_node=node_a)

        # B: chưa có mảnh nào nhưng đã biết A từ tracker (qua ANNOUNCE).
        pm_b = PieceManager(os.path.join(self.dir, "b", "nguon.bin"), meta)
        self.addCleanup(pm_b.close)
        node_b = self.node("B", pm_b)
        self.engine("B", pm_b, node_b, trackers).start_announcing(peer_node=node_b)
        self.assertIn("A", [p["peer_id"] for p in node_b.pex_for(meta["info_hash"]).known_peers()])

        # Tracker sập.
        tracker.stop()
        stopped.append(True)

        # C: chỉ biết B (ví dụ từ lần trước). Không có tracker, phải nhờ PEX mới biết A.
        pm_c = PieceManager(os.path.join(self.dir, "c", "nguon.bin"), meta)
        self.addCleanup(pm_c.close)
        node_c = self.node("C", pm_c)
        node_c.pex_for(meta["info_hash"]).add_direct(
            {"peer_id": "B", "ip": "127.0.0.1", "port": node_b.port})
        engine_c = self.engine("C", pm_c, node_c, trackers, max_workers=2, transport="tcp")
        engine_c.HEARTBEAT_INTERVAL = 0.5

        self.assertTrue(engine_c.start_download(peer_node=node_c))
        self.assertEqual(node_c.pex_for(meta["info_hash"]).source_of("A"), "pex")
        with open(self.src, "rb") as f1, open(pm_c.target_file_path, "rb") as f2:
            self.assertEqual(f1.read(), f2.read())

    def test_without_pex_knowledge_start_still_fails_when_tracker_is_down(self):
        meta = self.make_meta(free_port())
        pm = PieceManager(os.path.join(self.dir, "x", "nguon.bin"), meta)
        self.addCleanup(pm.close)
        node = self.node("X", pm)
        engine = self.engine("X", pm, node, [("127.0.0.1", free_port())])
        with self.assertRaises(ConnectionError):
            engine.start_announcing(peer_node=node)

    def test_responder_rate_limit_and_old_peer_silence(self):
        meta = self.make_meta(free_port())
        pm = PieceManager(self.src, meta)
        self.addCleanup(pm.close)
        pm.verify_all_pieces()
        node = self.node("S", pm)
        node.pex_for(meta["info_hash"]).add_from_tracker([{"peer_id": "Z", "ip": "10.1.1.1", "port": 7000}])

        def ask():
            conn = PeerConnection("Q", "S", meta["info_hash"], "127.0.0.1", node.port)
            self.assertTrue(conn.connect())
            try:
                return conn.exchange_pex([], 9999, timeout=0.6)
            finally:
                conn.close()

        self.assertEqual([p["peer_id"] for p in ask()], ["Z"])
        self.assertIsNone(ask())                       # hỏi dồn dập → bị từ chối, chờ hết hạn
        self.assertEqual(node.pex_for(meta["info_hash"]).source_of("Q"), "direct")

        # Máy bản cũ: không hiểu PEX, im lặng → chỉ mất một lần chờ ngắn.
        with mock.patch.object(PeerNode, "_handle_pex", lambda *a, **k: None):
            started = time.monotonic()
            self.assertIsNone(ask())
            self.assertLess(time.monotonic() - started, 2.0)


class BackupTrackerTest(_SwarmCase):
    def client(self, name, trackers, **kw):
        primary, *backups = trackers
        c = P2PClient(peer_id=name, listen_port=free_port(), tracker_host=primary[0],
                      tracker_port=primary[1], backup_trackers=backups, transport="tcp", **kw)
        c.my_ip = "127.0.0.1"
        c.start()
        self.addCleanup(c.stop)
        return c

    def test_download_through_backup_when_primary_is_down(self):
        t1, p1 = start_tracker()
        t2, p2 = start_tracker()
        self.addCleanup(t2.stop)
        stopped = []
        self.addCleanup(lambda: stopped or t1.stop())
        trackers = [("127.0.0.1", p1), ("127.0.0.1", p2)]

        seeder = self.client("seed_bt", trackers)
        meta_path = os.path.join(self.dir, "meta", "nguon.bin.meta.json")
        info_hash = seeder.share_file(self.src, meta_path)
        with open(meta_path, encoding="utf-8") as f:
            meta = json.load(f)
        self.assertEqual(meta["trackers"], [f"127.0.0.1:{p1}", f"127.0.0.1:{p2}"])
        # Danh sách tracker không làm đổi info_hash.
        self.assertEqual(meta["info_hash"], create_metainfo(self.src, tracker_url="khac:1")["info_hash"])

        t1.stop()
        stopped.append(True)

        # Leecher chỉ cấu hình tracker chính (đã sập); tracker dự phòng lấy từ meta.
        leecher = self.client("leech_bt", trackers[:1])
        self.assertTrue(wait_until(lambda: not leecher._signal_channel.channels()[trackers[0]].is_connected, 5))
        leecher.download_file(meta_path, os.path.join(self.dir, "down"))
        self.assertIn(trackers[1], leecher._signal_channel.channels())

        def done():
            item = next(t for t in leecher.snapshot()["tasks"] if t["info_hash"] == info_hash)
            return item["progress"] >= 100
        self.assertTrue(wait_until(done, 30))
        with open(self.src, "rb") as f1, open(os.path.join(self.dir, "down", "nguon.bin"), "rb") as f2:
            self.assertEqual(f1.read(), f2.read())

    def test_relay_opens_through_backup_tracker(self):
        t1, p1 = start_tracker()
        t2, p2 = start_tracker()
        self.addCleanup(t2.stop)
        trackers = [("127.0.0.1", p1), ("127.0.0.1", p2)]
        seeder = self.client("seed_relay", trackers)
        meta_path = os.path.join(self.dir, "meta", "r.meta.json")
        seeder.share_file(self.src, meta_path)
        t1.stop()
        self.assertTrue(wait_until(lambda: not seeder._signal_channel.channels()[trackers[0]].is_connected, 5))

        meta = json.load(open(meta_path, encoding="utf-8"))
        pm = PieceManager(os.path.join(self.dir, "r", "nguon.bin"), meta)
        self.addCleanup(pm.close)
        node = self.node("leech_relay", pm)
        engine = self.engine("leech_relay", pm, node, trackers)
        engine.is_running = True
        # ANNOUNCE như thật: tracker chính sập, tracker dự phòng trả về seeder.
        peers = engine._announce_to_tracker()
        self.assertEqual([p["peer_id"] for p in peers], ["seed_relay"])
        self.assertFalse(engine.tracker_pool.is_alive(trackers[0]))
        self.assertEqual(engine.tracker_pool.trackers_for("seed_relay")[0], trackers[1])

        sock = engine._open_relay("seed_relay")
        secure = engine._handshake_existing_socket(sock)
        self.assertIsNotNone(secure)
        conn = PeerConnection("leech_relay", "seed_relay", meta["info_hash"], "", 0)
        conn.attach_handshaken_socket(secure)
        self.assertTrue(all(conn.bitfield))
        conn.close()


class LearnTrackersFromMetaTest(unittest.TestCase):
    """Mở một meta có danh sách trackers để tải thì app tự thêm tracker dự phòng vào Cài đặt."""

    def setUp(self):
        from app.config import AppConfig
        from app.log_buffer import LogBuffer
        from app.peer_api import PeerApi
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.tracker, self.tport = start_tracker()
        self.addCleanup(self.tracker.stop)
        cfg = AppConfig(os.path.join(self.dir, "data"))
        cfg.values.update(tracker_host="127.0.0.1", tracker_port=self.tport,
                          listen_port=free_port(), auto_resume=False)
        self.cfg = cfg
        self.api = PeerApi(cfg, LogBuffer())
        self.api._client.my_ip = "127.0.0.1"
        self.api._start()
        self.addCleanup(self.api._client.stop)

    def _meta(self, extra):
        src = os.path.join(self.dir, "f.bin")
        with open(src, "wb") as f:
            f.write(os.urandom(5000))
        meta = create_metainfo(src, tracker_url=f"127.0.0.1:{self.tport}")
        meta.update(extra)
        path = os.path.join(self.dir, "f.meta.json")
        save_metainfo(meta, path)
        return path

    def test_download_learns_backup_trackers_and_saves_settings(self):
        backup = f"127.0.0.1:{free_port()}"
        legacy = f"127.0.0.1:{free_port()}"
        meta_path = self._meta({"tracker": legacy,
                                "trackers": [f"127.0.0.1:{self.tport}", backup]})
        started = time.monotonic()
        r = self.api.download(meta_path, os.path.join(self.dir, "down"))
        self.assertTrue(r["ok"], r)
        self.assertLess(time.monotonic() - started, 3.0)   # tracker chết không làm đứng nút Tải
        self.assertEqual(self.cfg["backup_trackers"], backup)
        self.assertIn(parse_tracker(backup), self.api._client.trackers)
        self.assertNotIn(parse_tracker(legacy), self.api._client.trackers)
        self.assertIn(parse_tracker(backup), self.api._client._signal_channel.channels())
        # Cài đặt đã lưu ra đĩa: mở lại app vẫn còn.
        from app.config import AppConfig
        self.assertEqual(AppConfig(os.path.join(self.dir, "data"))["backup_trackers"], backup)

    def test_old_meta_teaches_nothing(self):
        meta_path = self._meta({"tracker": f"127.0.0.1:{free_port()}"})
        self.assertTrue(self.api.download(meta_path, os.path.join(self.dir, "down"))["ok"])
        self.assertEqual(self.cfg["backup_trackers"], "")
        self.assertEqual(self.api._client.trackers, [("127.0.0.1", self.tport)])


if __name__ == "__main__":
    unittest.main()
