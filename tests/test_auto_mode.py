"""Chế độ auto: tải ngay qua relay, nâng ngầm lên UDP và tải từ nhiều seeder cùng lúc."""

import contextlib
import io
import os
import socket
import struct
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from nat.hole_punch import HolePunchManager
from nat.relay import RelayFullError, open_relay
from nat.signaling import TrackerSignalChannel
from nat.stun_client import NATInfo, NATType, STUNClient
from peer.client import P2PClient
from peer.transfer_engine import TransferEngine
from protocol.messages import send_msg
from storage.metainfo import create_metainfo, save_metainfo
from storage.piece_manager import PieceManager
from tracker.tracker_server import TrackerServer

PIECE = 16 * 1024


def wait_until(predicate, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


class AutoModeTestCase(unittest.TestCase):
    """Tracker và các client thật trên localhost; mặc định không nối TCP thẳng được."""

    direct_tcp = False

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = folder.name
        self.tracker = TrackerServer("127.0.0.1", 0)
        self.tracker.start()
        self.addCleanup(self.tracker.stop)
        if not self.direct_tcp:
            blocked = patch.object(TransferEngine, "_connect_and_handshake", return_value=None)
            blocked.start()
            self.addCleanup(blocked.stop)

    def client(self, name, upload_limit=None):
        """STUN giả trả đúng cổng UDP cục bộ nên đục lỗ trên localhost luôn thông."""
        def local_stun(_stun, sock):
            port = sock.getsockname()[1]
            return NATInfo("127.0.0.1", port, "127.0.0.1", port, NATType.UNKNOWN)

        with patch.object(STUNClient, "get_public_endpoint", local_stun), \
                patch.object(STUNClient, "gather_candidates", return_value=[]):
            client = P2PClient(name, listen_port=0, tracker_host="127.0.0.1",
                               tracker_port=self.tracker.port, advertise_ip="127.0.0.1")
            client.node.upload_rate_limit = upload_limit  # chỉ hãm TCP/relay, không hãm UDP
            client.start()
        self.addCleanup(client.stop)
        return client

    def share(self, *seeders, pieces=64):
        self.data = os.urandom(pieces * PIECE - 100)
        source = os.path.join(self.folder, "file.bin")
        with open(source, "wb") as handle:
            handle.write(self.data)
        self.meta = source + ".meta.json"
        save_metainfo(create_metainfo(source, piece_length=PIECE), self.meta)
        for seeder in seeders:
            self.info_hash = seeder.share_file(source, self.meta)

    def download(self, leecher):
        leecher.download_file(self.meta, os.path.join(self.folder, "downloads"))
        self.pm = leecher._tasks[self.info_hash]["pm"]
        self.engine = leecher._tasks[self.info_hash]["engine"]

    def used(self, path, peer_id):
        """Đã có mảnh hợp lệ nào tới từ ``peer_id`` qua ``path`` chưa."""
        return self.engine._selectors[path].get_peer_stats(peer_id).estimated_rate is not None

    def assert_completes(self, timeout):
        self.assertTrue(wait_until(self.pm.is_complete, timeout),
                        f"mới có {self.pm.completed_pieces_count()}/{self.pm.num_pieces} mảnh")
        with open(self.pm.target_file_path, "rb") as handle:
            self.assertEqual(handle.read(), self.data)


class RelayFirstTests(AutoModeTestCase):
    def test_first_piece_arrives_by_relay_while_punching_never_succeeds(self):
        seeder, leecher = self.client("seeder", upload_limit=1024 * 1024), self.client("leecher")
        self.share(seeder)
        with patch.object(TrackerSignalChannel, "request_punch", return_value=True) as punch:
            self.download(leecher)
            self.assertTrue(wait_until(self.pm.completed_pieces_count, 3.0))
            self.assertEqual(self.engine.current_path, "RELAY")
            self.assertTrue(self.engine.path_encrypted)
            self.assert_completes(4.0)
        punch.assert_called_with("seeder")  # vẫn thử đục lỗ trong lúc relay đang tải


class UdpUpgradeTests(AutoModeTestCase):
    """Relay bị hãm còn 16 mảnh/giây; mỗi mảnh UDP chậm lại một chút để thấy được lúc chuyển đường."""

    def setUp(self):
        super().setUp()
        for name, value in (("PUNCH_RETRY_INTERVAL", 0.3), ("PUNCH_SLOW_INTERVAL", 0.6),
                            ("UDP_SILENCE_LIMIT", 0.5)):
            changed = patch.object(TransferEngine, name, value)
            changed.start()
            self.addCleanup(changed.stop)
        self.seeder = self.client("seeder", upload_limit=16 * PIECE)
        self.leecher = self.client("leecher")
        real_request = self.leecher._udp_transfer.request_piece

        def slow_request(*args, **kwargs):
            data = real_request(*args, timeout=1.0, **kwargs)
            time.sleep(0.05)
            return data
        self.leecher._udp_transfer.request_piece = slow_request

    def relay_sessions(self):
        return len(self.tracker.relay._sessions)

    def switch_to_udp(self):
        """Chờ tới khi UDP thay hẳn relay mà file vẫn chưa tải xong."""
        self.assertTrue(wait_until(lambda: self.used("DIRECT_UDP", "seeder"), 4.0))
        self.assertTrue(wait_until(lambda: not self.relay_sessions(), 2.0))
        self.assertFalse(self.pm.is_complete())

    def test_udp_replaces_relay_in_the_background(self):
        self.share(self.seeder, pieces=192)
        real_punch, allowed = TrackerSignalChannel.request_punch, []
        with patch.object(TrackerSignalChannel, "request_punch", autospec=True,
                          side_effect=lambda *args: bool(allowed) and real_punch(*args)):
            self.download(self.leecher)
            self.assertTrue(wait_until(lambda: self.used("RELAY", "seeder"), 3.0))
            self.assertFalse(self.used("DIRECT_UDP", "seeder"))
            allowed.append(True)
            sessions = patch.object(self.engine, "_download_udp_session", side_effect=self.engine._download_udp_session)
            with sessions as started:
                self.switch_to_udp()
                self.assert_completes(6.0)
                time.sleep(0.4)
        self.assertEqual(self.engine.current_path, "DIRECT_UDP")
        started.assert_called_once()  # xong file thì không mở thêm phiên rỗng

    def test_relay_resumes_during_a_short_udp_outage(self):
        self.share(self.seeder, pieces=256)
        self.download(self.leecher)
        self.switch_to_udp()
        self.seeder._udp_transfer._closed.set()  # gói UDP không còn được trả lời, máy kia vẫn sống
        self.assertTrue(wait_until(self.relay_sessions, 2.0))
        have = self.pm.completed_pieces_count()
        self.assertTrue(wait_until(lambda: self.pm.completed_pieces_count() > have, 2.0))
        self.seeder._udp_transfer._closed.clear()
        self.assertTrue(wait_until(lambda: not self.relay_sessions(), 4.0))
        self.assert_completes(6.0)

    def test_udp_is_punched_again_after_it_broke_for_good(self):
        self.share(self.seeder, pieces=320)
        self.download(self.leecher)
        self.switch_to_udp()
        self.seeder._udp_transfer._closed.set()
        manager = self.leecher._hole_punch_mgr
        self.assertTrue(wait_until(lambda: manager.get_endpoint("seeder") is None, 8.0))
        self.assertTrue(self.relay_sessions())
        self.seeder._udp_transfer._closed.clear()
        self.assertTrue(wait_until(lambda: not self.relay_sessions(), 6.0))
        self.assertIsNotNone(manager.get_endpoint("seeder"))
        self.assertFalse(self.pm.is_complete())
        self.assert_completes(8.0)

    def test_udp_that_never_delivers_does_not_slow_the_relay_down(self):
        self.share(self.seeder, pieces=48)
        self.seeder._udp_transfer._closed.set()  # đục lỗ thông nhưng không mảnh nào tới
        self.download(self.leecher)
        self.assert_completes(4.5)  # riêng relay cần 3 giây
        self.assertIsNotNone(self.leecher._hole_punch_mgr.get_endpoint("seeder"))

    def test_udp_works_while_relay_is_full(self):
        self.share(self.seeder, pieces=64)
        self.tracker.relay.MAX_SESSIONS = 0
        self.download(self.leecher)
        self.assert_completes(5.0)

    def test_udp_and_relay_seeders_work_together(self):
        relay_only = self.client("relay_only", upload_limit=16 * PIECE)
        self.share(self.seeder, relay_only, pieces=192)
        real_punch = TrackerSignalChannel.request_punch
        with patch.object(TrackerSignalChannel, "request_punch", autospec=True,
                          side_effect=lambda channel, target: target == "seeder" and real_punch(channel, target)):
            self.download(self.leecher)
            self.assertTrue(wait_until(lambda: self.used("DIRECT_UDP", "seeder"), 4.0))
            have = relay_only.node.file_uploaded_bytes(self.info_hash)
            self.assert_completes(6.0)
        self.assertGreater(relay_only.node.file_uploaded_bytes(self.info_hash), have)

    def test_peer_on_udp_is_listed_for_the_interface(self):
        self.share(self.seeder, pieces=192)
        self.download(self.leecher)
        self.switch_to_udp()
        peers = self.leecher.snapshot()["tasks"][0]["download_peers"]
        self.assertEqual([(peer["peer_id"], peer["port"], peer["have"]) for peer in peers],
                         [("seeder", self.seeder.listen_port, 192)])

    def test_pause_while_on_udp_and_resume(self):
        self.share(self.seeder, pieces=192)
        self.download(self.leecher)
        self.switch_to_udp()
        started = time.monotonic()
        self.assertTrue(self.leecher.pause_task(self.info_hash))
        self.assertLess(time.monotonic() - started, 2.0)
        self.assertTrue(self.leecher.resume_task(self.info_hash))
        self.assertTrue(wait_until(self.relay_sessions, 2.0))  # có dữ liệu ngay, không chờ UDP
        self.assert_completes(16.0)


class FakeStunServer:
    """STUN trên localhost, trả về IP công khai do test đặt; ``None`` là không trả lời."""

    def __init__(self, public_ip):
        self.public_ip = public_ip
        self.forge = False
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        while True:
            try:
                request, address = self.sock.recvfrom(2048)
            except OSError:
                return
            if self.public_ip is None:
                continue
            transaction = b"x" * 12 if self.forge else request[8:20]
            ip = bytes(a ^ b for a, b in zip(socket.inet_aton(self.public_ip), b"\x21\x12\xa4\x42"))
            mapped = struct.pack(">HHBBH", 0x0020, 8, 0, 1, address[1] ^ 0x2112) + ip
            self.sock.sendto(struct.pack(">HHI12s", 0x0101, len(mapped), 0x2112A442, transaction)
                             + mapped, address)


class NetworkChangeTests(unittest.TestCase):
    """Đổi Wi-Fi ↔ 4G giữa chừng: địa chỉ mới được dùng ngay, không phải mở lại app."""

    OLD, NEW = "203.0.113.1", "198.51.100.7"

    def setUp(self):
        self.tracker = TrackerServer("127.0.0.1", 0)
        self.tracker.start()
        self.addCleanup(self.tracker.stop)
        self.stun = FakeStunServer(self.OLD)
        self.addCleanup(self.stun.sock.close)
        self.lan_ip = "192.168.1.2"
        for changed in (
                patch("nat.stun_client.DEFAULT_STUN_SERVERS", [self.stun.sock.getsockname()]),
                patch("peer.client.get_local_ip", side_effect=lambda: self.lan_ip),
                patch.object(STUNClient, "_get_local_ip", side_effect=lambda: self.lan_ip),
                patch.object(HolePunchManager, "KEEPALIVE_INTERVAL", 0.1)):
            changed.start()
            self.addCleanup(changed.stop)

    def client(self, **options):
        client = P2PClient("mover", listen_port=0, tracker_host="127.0.0.1",
                           tracker_port=self.tracker.port, **options)
        client.start()
        self.addCleanup(client.stop)
        self.assertTrue(wait_until(lambda: self.registered(), 2.0))
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        source = os.path.join(folder.name, "file.bin")
        with open(source, "wb") as handle:
            handle.write(b"data")
        info_hash = client.share_file(source, source + ".meta.json")
        self.engine = client._tasks[info_hash]["engine"]
        return client

    def registered(self):
        return self.tracker.state.get_signal_info("mover")

    def test_new_address_reaches_tracker_and_running_downloads(self):
        client = self.client()
        port = client.listen_port
        self.assertEqual((self.registered()["ip"], self.registered()["udp_port"]), (self.OLD, port))
        client._hole_punch_mgr._connected_endpoints["seeder"] = ("203.0.113.9", 5000)
        self.lan_ip, self.stun.public_ip = "10.20.30.40", self.NEW
        self.assertTrue(wait_until(lambda: (self.registered() or {}).get("ip") == self.NEW, 2.0))
        self.assertEqual(self.registered()["udp_port"], port)
        self.assertEqual(self.registered()["candidates"], [
            {"ip": "10.20.30.40", "port": port, "type": "host"},
            {"ip": self.NEW, "port": port, "type": "srflx"}])
        self.assertEqual(client.nat_info.endpoint(), (self.NEW, port))
        self.assertIs(self.engine.nat_info, client.nat_info)
        self.assertEqual((client.my_ip, self.engine.my_ip), ("10.20.30.40", "10.20.30.40"))
        self.assertIsNone(client._hole_punch_mgr.get_endpoint("seeder"))  # ánh xạ cũ đã chết

    def test_new_address_reaches_every_tracker(self):
        backup = TrackerServer("127.0.0.1", 0)
        backup.start()
        self.addCleanup(backup.stop)
        self.client(backup_trackers=[("127.0.0.1", backup.port)])
        self.lan_ip, self.stun.public_ip = "10.20.30.40", self.NEW
        for tracker in (self.tracker, backup):
            self.assertTrue(wait_until(
                lambda: (tracker.state.get_signal_info("mover") or {}).get("ip") == self.NEW, 2.0))

    def test_unchanged_address_does_not_register_again(self):
        client = self.client()
        channel, nat_info = self.registered()["sock"], client.nat_info
        time.sleep(0.6)
        self.assertIs(self.registered()["sock"], channel)
        self.assertIs(client.nat_info, nat_info)

    def test_forged_stun_reply_is_ignored(self):
        client = self.client()
        self.stun.forge, self.stun.public_ip = True, self.NEW
        time.sleep(0.5)
        self.assertEqual(client.nat_info.public_ip, self.OLD)

    def test_advertised_address_is_kept(self):
        client = self.client(advertise_ip="100.82.132.18")
        self.lan_ip, self.stun.public_ip = "10.20.30.40", self.NEW
        self.assertTrue(wait_until(lambda: client.nat_info.public_ip == self.NEW, 2.0))
        self.assertEqual((client.my_ip, self.engine.my_ip), ("100.82.132.18", "100.82.132.18"))

    def test_app_opened_offline_gets_udp_when_network_is_back(self):
        self.stun.public_ip = None
        with patch.object(STUNClient, "get_public_endpoint", return_value=None):
            client = self.client()
        self.assertIsNone(client.nat_info)
        self.stun.public_ip = self.NEW
        self.assertTrue(wait_until(lambda: (self.registered() or {}).get("udp_port") == client.listen_port, 2.0))
        self.assertEqual(client.nat_info.public_ip, self.NEW)
        self.assertIs(self.engine.nat_info, client.nat_info)


class PunchScheduleTests(unittest.TestCase):
    """Đục lỗ ngầm: mỗi lúc một peer, hỏng 3 lần thì giãn ra."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        source = os.path.join(folder.name, "source.bin")
        with open(source, "wb") as handle:
            handle.write(b"x")
        pm = PieceManager(os.path.join(folder.name, "target.bin"), create_metainfo(source))
        self.addCleanup(pm.close)
        self.requested, self.endpoints, self.heard, self.now = [], {}, {}, 1000.0
        self.engine = TransferEngine(
            "leecher", "localhost", 8000, 6881, pm, transport="auto",
            nat_info=NATInfo("203.0.113.1", 40000, "192.168.1.2", 6881, NATType.UNKNOWN),
            signal_channel=SimpleNamespace(is_connected=True, request_punch=self.requested.append),
            udp_transfer=SimpleNamespace(manager=SimpleNamespace(
                get_endpoint=self.endpoints.get, last_heard=lambda peer: self.heard.get(peer, self.now),
                KEEPALIVE_INTERVAL=HolePunchManager.KEEPALIVE_INTERVAL)))
        clock = patch("peer.transfer_engine.time.monotonic", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)

    def find(self, *names, **fields):
        return self.engine._find_udp_peer(
            [{"peer_id": name, "left": 0, "udp_port": 40000, **fields} for name in names])

    def test_one_peer_is_punched_at_a_time(self):
        self.assertIsNone(self.find("a", "b"))
        self.now += 1
        self.assertIsNone(self.find("a", "b"))
        self.assertEqual(self.requested, ["a"])
        self.now += 5
        self.find("a", "b")
        self.assertEqual(self.requested, ["a", "b"])
        self.now += 1
        self.endpoints["b"] = ("203.0.113.9", 5000)
        self.assertEqual(self.find("a", "b"), "b")
        self.find("a")  # b đã xong nên không phải chờ hết lượt của b
        self.assertEqual(self.requested, ["a", "b", "a"])

    def test_retries_slow_down_after_three_failures(self):
        times = []
        for _ in range(200):
            self.find("a")
            if len(self.requested) > len(times):
                times.append(self.now - 1000.0)
            self.now += 1
        self.assertEqual(times, [0, 6, 12, 72, 132, 192])

    def test_hole_left_idle_is_punched_again(self):
        self.endpoints["a"], self.heard["a"] = ("203.0.113.9", 5000), self.now
        self.now += 14
        self.assertEqual(self.find("a"), "a")
        self.now += 60  # tạm dừng một phút: NAT có thể đã đóng lỗ
        self.assertIsNone(self.find("a"))
        self.assertEqual(self.requested, ["a"])

    def test_only_seeders_with_a_udp_address_are_punched(self):
        self.find("a", left=100)
        self.find("b", udp_port=0)
        self.assertEqual(self.requested, [])


class ManySeedersTests(AutoModeTestCase):
    def upload_shares(self, *seeders):
        return [seeder.node.file_uploaded_bytes(self.info_hash) / len(self.data) for seeder in seeders]

    def test_two_seeders_share_the_work_over_relay(self):
        first, second = (self.client(name, upload_limit=512 * 1024) for name in ("s1", "s2"))
        leecher = self.client("leecher")
        self.share(first, second)
        with patch.object(TrackerSignalChannel, "request_punch", return_value=False):
            self.download(leecher)
            self.assert_completes(5.0)
        self.assertGreater(min(self.upload_shares(first, second)), 0.25)

    def test_slow_seeder_does_not_hold_back_the_last_pieces(self):
        # Máy chậm cần 2 giây cho mỗi mảnh, tức 8 giây cho 4 mảnh nó được giao lúc đầu.
        fast, slow = self.client("fast", upload_limit=2 * 1024 * 1024), self.client("slow", upload_limit=PIECE / 2)
        leecher = self.client("leecher")
        self.share(fast, slow)
        with patch.object(TrackerSignalChannel, "request_punch", return_value=False):
            self.download(leecher)
            self.assert_completes(4.0)

    def test_download_continues_when_one_seeder_leaves(self):
        first, second = (self.client(name, upload_limit=256 * 1024) for name in ("s1", "s2"))
        leecher = self.client("leecher")
        self.share(first, second)
        with patch.object(TrackerSignalChannel, "request_punch", return_value=False):
            self.download(leecher)
            self.assertTrue(wait_until(lambda: self.used("RELAY", "s1") and self.used("RELAY", "s2"), 4.0))
            first.stop()
            self.assert_completes(8.0)

    def test_failed_relay_is_retried_while_another_seeder_is_downloading(self):
        first, second = (self.client(name, upload_limit=48 * 1024) for name in ("s1", "s2"))
        leecher = self.client("leecher")
        self.share(first, second)
        errors = [ConnectionError("Hết hạn chờ peer vào relay")]  # kênh signaling cũ của s1 đã chết

        def flaky_relay(*args, **kwargs):
            if args[3] == "s1" and errors:
                raise errors.pop()
            return open_relay(*args, **kwargs)
        with patch.object(TrackerSignalChannel, "request_punch", return_value=False), \
                patch("peer.transfer_engine.open_relay", side_effect=flaky_relay):
            self.download(leecher)
            self.assertTrue(wait_until(lambda: self.used("RELAY", "s2"), 3.0))
            self.assertTrue(wait_until(lambda: self.used("RELAY", "s1"), 5.0))

    def test_relay_is_kept_for_seeders(self):
        # Hai máy đang tải dở mà mở relay tới cả nhau thì mau chạm giới hạn phiên của VPS.
        seeder, other, leecher = self.client("seeder", upload_limit=256 * 1024), self.client("other"), self.client("leecher")
        self.share(seeder)
        with patch.object(TrackerSignalChannel, "request_punch", return_value=False):
            other.download_file(self.meta, os.path.join(self.folder, "other"))
            self.assertTrue(wait_until(lambda: other._tasks[self.info_hash]["pm"].completed_pieces_count() > 8, 4.0))
            targets = set()
            with patch("peer.transfer_engine.open_relay", side_effect=lambda *args, **kwargs: (
                    targets.add(args[3]), open_relay(*args, **kwargs))[1]):
                self.download(leecher)
                self.assert_completes(8.0)
        self.assertLessEqual(targets, {"seeder"})

    def test_download_peers_are_listed_for_the_interface(self):
        first, second = (self.client(name, upload_limit=256 * 1024) for name in ("s1", "s2"))
        leecher = self.client("leecher")
        self.share(first, second)
        with patch.object(TrackerSignalChannel, "request_punch", return_value=False):
            self.download(leecher)

            def listed():
                peers = leecher.snapshot()["tasks"][0]["download_peers"]
                return {peer["peer_id"]: peer["have"] for peer in peers}
            self.assertTrue(wait_until(lambda: listed() == {"s1": 64, "s2": 64}, 3.0), listed())
            self.assert_completes(8.0)

    def test_pause_closes_every_session_and_resume_finishes(self):
        first, second = (self.client(name, upload_limit=256 * 1024) for name in ("s1", "s2"))
        leecher = self.client("leecher")
        self.share(first, second)
        with patch.object(TrackerSignalChannel, "request_punch", return_value=False):
            self.download(leecher)
            self.assertTrue(wait_until(lambda: self.used("RELAY", "s1") and self.used("RELAY", "s2"), 4.0))
            started = time.monotonic()
            self.assertTrue(leecher.pause_task(self.info_hash))
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertTrue(wait_until(lambda: not self.tracker.relay._sessions, 1.0))
            have = self.pm.completed_pieces_count()
            time.sleep(0.3)
            self.assertEqual(self.pm.completed_pieces_count(), have)
            self.assertLess(have, self.pm.num_pieces)
            self.assertTrue(leecher.resume_task(self.info_hash))
            self.assert_completes(8.0)


class ManySeedersDirectTcpTests(ManySeedersTests):
    """Cùng các tình huống trên khi nối TCP thẳng được."""

    direct_tcp = True

    def used(self, path, peer_id):
        return super().used("DIRECT_TCP", peer_id)


class LeechersTogetherTests(AutoModeTestCase):
    direct_tcp = True

    def test_machines_joining_together_take_pieces_from_each_other(self):
        seeder = self.client("seeder", upload_limit=32 * PIECE)
        leechers = [self.client(name, upload_limit=32 * PIECE) for name in ("one", "two")]
        self.share(seeder)
        for leecher in leechers:
            leecher.download_file(self.meta, os.path.join(self.folder, leecher.peer_id))
        one, two = (leecher._tasks[self.info_hash] for leecher in leechers)
        self.assertTrue(wait_until(lambda: one["pm"].is_complete() and two["pm"].is_complete(), 10.0))
        self.assertGreater(one["engine"]._received_from("two"), 0)
        self.assertGreater(two["engine"]._received_from("one"), 0)


class ClaimPieceTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        source = os.path.join(folder.name, "source.bin")
        with open(source, "wb") as handle:
            handle.write(os.urandom(4 * 1024))
        self.pm = PieceManager(os.path.join(folder.name, "target.bin"),
                               create_metainfo(source, piece_length=1024))
        self.addCleanup(self.pm.close)
        self.engine = TransferEngine("leecher", "localhost", 8000, 6881, self.pm, transport="auto")

    def test_sessions_never_get_the_same_free_piece(self):
        everything = [True] * 4
        claimed = [self.engine._claim_piece(everything, set()) for _ in range(4)]
        self.assertEqual(sorted(claimed), [0, 1, 2, 3])

    def test_only_pieces_the_peer_has_are_claimed(self):
        self.pm.bitfield[1] = True
        has_one_and_two = [False, True, True, False]
        self.assertEqual(self.engine._claim_piece(has_one_and_two, set()), 2)

    def test_idle_session_duplicates_a_piece_stuck_elsewhere(self):
        for _ in range(4):
            self.engine._claim_piece([True] * 4, set())
        self.assertIsNone(self.engine._claim_piece([True] * 4, {0, 1}))  # còn mảnh đang chờ: không tải trùng
        self.assertIn(self.engine._claim_piece([True] * 4, set()), range(4))

    def test_no_duplicate_while_another_piece_is_still_free(self):
        only_first = [True, False, False, False]
        self.assertEqual(self.engine._claim_piece(only_first, set()), 0)
        self.assertIsNone(self.engine._claim_piece(only_first, set()))

    def test_network_change_ends_the_udp_session_at_once(self):
        waiting = threading.Event()

        def silent_request(_peer, _hash, _index, _length, cancel_event):
            waiting.set()
            cancel_event.wait(5.0)
        self.engine.udp_transfer = SimpleNamespace(request_piece=silent_request)
        self.engine.nat_info = NATInfo("203.0.113.1", 6881, "192.168.1.2", 6881, NATType.UNKNOWN)
        self.engine.is_running = True
        session = threading.Thread(target=self.engine._download_udp_session, args=("seeder",))
        session.start()
        self.assertTrue(waiting.wait(2.0))
        self.engine.nat_info = NATInfo("198.51.100.7", 6881, "10.20.30.40", 6881, NATType.UNKNOWN)
        session.join(1.0)
        ended = not session.is_alive()
        self.engine.is_running = False
        session.join()
        self.assertTrue(ended)
        self.assertEqual(self.engine.in_flight_pieces, set())  # trả mảnh lại cho relay

    def test_rarest_piece_goes_first(self):
        self.engine.connected_peers = {"a": {"bitfield": [True, True, False, True]},
                                       "b": {"bitfield": [True, True, False, True]}}
        self.assertEqual(self.engine._claim_piece([True] * 4, set()), 2)

    def test_rarity_follows_the_swarm(self):
        self.engine.connected_peers = {"a": {"bitfield": [True, True, False, True]}}
        self.assertEqual(self.engine._claim_piece([True] * 4, set()), 2)
        self.engine.connected_peers = {"a": {"bitfield": [True, False, True, True]}}
        time.sleep(1.1)  # thứ tự được xếp lại mỗi giây
        self.assertEqual(self.engine._claim_piece([True] * 4, set()), 1)

    def test_claiming_stays_cheap_for_a_very_large_file(self):
        pieces = 16000  # chừng 16 GB
        meta = {"info_hash": "ab" * 32, "info": {"name": "big", "file_size": pieces, "piece_length": 1,
                                                 "pieces": ["00" * 32] * pieces}}
        with tempfile.TemporaryDirectory() as folder:
            pm = PieceManager(os.path.join(folder, "big"), meta)
            engine = TransferEngine("leecher", "localhost", 8000, 6881, pm, transport="auto")
            everything = [True] * pieces
            engine.connected_peers = {str(peer): {"bitfield": everything} for peer in range(4)}
            started = time.perf_counter()
            claimed = {engine._claim_piece(everything, set()) for _ in range(200)}
            elapsed = time.perf_counter() - started
            pm.close()
        self.assertEqual(len(claimed), 200)
        self.assertLess(elapsed, 0.5)  # 200 mảnh 1 MB là 2 giây tải ở 100 MB/s


class WaitInsteadOfFailTests(unittest.TestCase):
    """Mất mạng tạm thời hay relay hết chỗ thì chờ; chỉ báo hỏng khi có peer mà không tải được gì."""

    PEER = {"peer_id": "seeder", "ip": "127.0.0.1", "port": 6881}

    def run_rounds(self, open_relay_error, tracker_ok, rounds=15):
        """Chạy các lượt liên tiếp với tracker và relay giả, tắt khoảng nghỉ; trả về log đã in."""
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            with open(source, "wb") as handle:
                handle.write(os.urandom(1024))
            pm = PieceManager(os.path.join(folder, "target.bin"), create_metainfo(source))
            engine = TransferEngine("leecher", "localhost", 8000, 6881, pm, transport="auto")
            engine.is_running = True
            engine.peer_node = None
            self.calls = 0

            def announce(**_kwargs):
                self.calls += 1
                engine.tracker_ok = tracker_ok or self.calls == 1
                if self.calls > rounds:
                    engine.is_running = False
                return [self.PEER] if engine.tracker_ok else []

            log = io.StringIO()
            with patch.object(engine, "_announce_to_tracker", side_effect=announce), \
                    patch.object(engine, "_connect_and_handshake", return_value=None), \
                    patch("peer.transfer_engine.open_relay", side_effect=open_relay_error), \
                    patch("peer.transfer_engine.time.sleep"), contextlib.redirect_stdout(log):
                engine._auto_worker_loop()
            pm.close()
            return log.getvalue()

    def test_offline_download_keeps_waiting(self):
        log = self.run_rounds(ConnectionError("mất mạng"), tracker_ok=False)
        self.assertGreater(self.calls, 15)
        self.assertNotIn("Không tải được", log)

    def test_unfinished_peers_are_relayed_when_there_is_no_seeder(self):
        with patch.dict(self.PEER, left=500):
            log = self.run_rounds(ConnectionError("peer từ chối"), tracker_ok=True)
        self.assertIn("RELAY tới seeder lỗi: peer từ chối", log)

    def test_seeder_the_tracker_no_longer_lists_does_not_block_live_peers(self):
        """Seeder đã rời đi vẫn nằm trong danh sách nhớ của PEX (có "source"): không được tính là còn seeder."""
        with tempfile.TemporaryDirectory() as folder:
            source = os.path.join(folder, "source.bin")
            with open(source, "wb") as handle:
                handle.write(b"x")
            pm = PieceManager(os.path.join(folder, "target.bin"), create_metainfo(source))
            engine = TransferEngine("leecher", "localhost", 8000, 6881, pm, max_workers=1, transport="auto")
            engine.is_running, tried = True, []

            def peer_loop(peer, use_relay):
                tried.append((peer["peer_id"], use_relay))
                engine.is_running = False

            peers = [{**self.PEER, "peer_id": "gone", "left": 0, "source": "tracker"},
                     {**self.PEER, "peer_id": "live", "left": 500}]
            with patch.object(engine, "_discover_peers", return_value=peers), \
                    patch.object(engine, "_auto_peer_loop", side_effect=peer_loop):
                engine._auto_worker_loop()
            pm.close()
        self.assertEqual(tried, [("live", True)])

    def test_relay_socket_is_closed_when_handshake_fails(self):
        ours, theirs = socket.socketpair()
        self.addCleanup(theirs.close)
        send_msg(theirs, {"type": "ERROR"})
        self.run_rounds([ours] + [ConnectionError("hết")] * 20, tracker_ok=True)
        self.assertEqual(ours.fileno(), -1)

    def test_full_relay_keeps_waiting(self):
        log = self.run_rounds(RelayFullError("Relay đã đạt giới hạn phiên"), tracker_ok=True)
        self.assertGreater(self.calls, 15)
        self.assertNotIn("Không tải được", log)

    def test_unusable_peer_is_reported_after_ten_rounds(self):
        log = self.run_rounds(ConnectionError("peer từ chối"), tracker_ok=True)
        self.assertLessEqual(self.calls, 11)
        self.assertIn("Không tải được qua RELAY sau 10 lượt", log)


if __name__ == "__main__":
    unittest.main()
