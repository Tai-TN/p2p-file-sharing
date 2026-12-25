"""Kiểm thử thống kê tracker, cổng quản trị cục bộ và lệnh tracker_ctl."""
import os
import socket
import time
import unittest
from unittest.mock import patch

import tracker_ctl
from nat.relay import join_relay, open_relay
from nat.signaling import TrackerSignalChannel
from protocol.auth import connect_tracker
from protocol.messages import create_announce_msg, recv_msg, send_msg
from tracker.admin import AdminServer
from tracker.stats import ByteMeter, infer_nat_type
from tracker.tracker_server import TrackerServer

HX = "ab" * 32


def srflx(ip, port):
    return {"ip": ip, "port": port, "type": "srflx"}


class ByteMeterTest(unittest.TestCase):
    def test_rate_uses_only_the_window_and_total_keeps_everything(self):
        meter = ByteMeter(window=5)
        meter.add(500, now=100.2)
        meter.add(500, now=101.9)
        self.assertEqual(meter.rate(now=102), 200)
        self.assertEqual(meter.rate(now=105.5), 100)
        self.assertEqual(meter.rate(now=200), 0)
        self.assertEqual(meter.total, 1000)


class NatTypeTest(unittest.TestCase):
    def test_types_from_signal_candidates(self):
        host = {"ip": "192.168.1.5", "port": 6881, "type": "host"}
        one, other = srflx("8.8.8.8", 40000), srflx("8.8.8.8", 40001)
        self.assertEqual(infer_nat_type("192.168.1.5", 0, []), "no_stun")
        self.assertEqual(infer_nat_type("8.8.8.8", 40000, [host, one, other]), "symmetric")
        self.assertEqual(infer_nat_type("8.8.8.8", 40000, [host, one]), "unknown")
        self.assertEqual(infer_nat_type("8.8.8.8", 6881, [dict(host, ip="8.8.8.8")]), "open")


class TrackerStatsTest(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, {"P2P_TRACKER_SECRET": "test-secret"})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.tracker = TrackerServer("127.0.0.1", 0)
        self.tracker.start()
        self.addCleanup(self.tracker.stop)
        self.admin = AdminServer(self.tracker, 0)
        self.admin.start()
        self.addCleanup(self.admin.stop)

    def stats(self):
        return tracker_ctl.request(self.admin.port, {"cmd": "stats"})["stats"]

    def peer(self, peer_id):
        return next(p for p in self.stats()["peers"] if p["peer_id"] == peer_id)

    def announce(self, peer_id, left=0, **extra):
        with connect_tracker("127.0.0.1", self.tracker.port) as sock:
            send_msg(sock, create_announce_msg(HX, peer_id, 6881, ip="192.168.1.5", left=left,
                                               downloaded=100, name="phim.mkv", **extra))
            self.assertEqual(recv_msg(sock)["status"], "OK")

    def signal(self, peer_id, ip="8.8.8.8", udp_port=40000, candidates=None):
        channel = TrackerSignalChannel("127.0.0.1", self.tracker.port, peer_id, ip, udp_port, 6881,
                                       candidates=candidates)
        self.addCleanup(channel.stop)
        self.assertTrue(channel.start())
        return channel

    def test_peer_row_merges_announce_and_signal(self):
        self.announce("seeder")
        self.assertIsNone(self.peer("seeder")["signal_seconds"])
        channel = self.signal("seeder", candidates=[srflx("8.8.8.8", 40000), srflx("8.8.8.8", 40001)])
        row = self.peer("seeder")
        # Kết nối từ loopback nên dùng IP do STUN báo.
        self.assertEqual((row["public_ip"], row["nat"], row["seeding"]), ("8.8.8.8", "symmetric", 1))
        self.assertIsNotNone(row["signal_seconds"])
        self.assertEqual(self.stats()["signal_count"], 1)

        channel.stop()
        deadline = time.monotonic() + 3
        while self.stats()["signal_count"] and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(self.stats()["signal_count"], 0)

    def test_punch_requests_are_counted(self):
        channel = self.signal("a")
        channel.request_punch("khong_ton_tai")
        deadline = time.monotonic() + 3
        while not self.stats()["punch"]["offline"] and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(self.stats()["punch"], {"requests": 1, "offline": 1})

    def test_relay_bytes_match_what_was_sent(self):
        self.announce("seeder")
        self.announce("leecher", left=50)
        invites = []
        channel = TrackerSignalChannel("127.0.0.1", self.tracker.port, "seeder", "8.8.8.8", 40000, 6881)
        channel.on_relay_invite = lambda msg: invites.append(
            join_relay("127.0.0.1", self.tracker.port, "seeder", msg["session_id"], msg["join_token"]))
        self.addCleanup(channel.stop)
        self.assertTrue(channel.start())

        leecher = open_relay("127.0.0.1", self.tracker.port, "leecher", "seeder", HX)
        deadline = time.monotonic() + 3
        while not invites and time.monotonic() < deadline:
            time.sleep(0.02)
        seeder = invites[0]
        payload = os.urandom(300_000)
        leecher.sendall(b"x" * 1000)
        seeder.sendall(payload)
        received = b""
        while len(received) < len(payload):
            received += leecher.recv(65536)
        self.assertEqual(received, payload)

        deadline = time.monotonic() + 3
        while self.stats()["relay"]["total_bytes"] < 301_000 and time.monotonic() < deadline:
            time.sleep(0.02)
        relay = self.stats()["relay"]
        self.assertEqual((relay["total_bytes"], relay["opened"]), (301_000, 1))
        session = relay["sessions"][0]
        self.assertEqual((session["requester"], session["target"], session["file"], session["bytes"]),
                         ("leecher", "seeder", "phim.mkv", 301_000))
        self.assertGreater(session["rate"], 0)
        self.assertEqual(self.peer("leecher")["relay_bytes"], 301_000)

        leecher.close()
        seeder.close()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if not self.stats()["relay"]["sessions"] and self.peer("seeder")["relay_bytes"]:
                break
            time.sleep(0.02)
        self.assertEqual(self.stats()["relay"]["sessions"], [])
        self.assertEqual(self.peer("seeder")["relay_bytes"], 301_000)

    def test_kick_block_and_unblock(self):
        def run(cmd):
            return tracker_ctl.request(self.admin.port, {"cmd": cmd, "peer_id": "xau"})["message"]

        self.announce("xau")
        self.assertIn("1 file", run("kick"))
        self.assertEqual(self.stats()["peer_count"], 0)
        with self.assertRaises(tracker_ctl.ControlError):
            run("kick")
        run("block")
        self.assertEqual(self.stats()["blocked_peer_ids"], ["xau"])
        run("unblock")
        self.assertEqual(self.stats()["blocked_peer_ids"], [])

    def test_admin_port_requires_secret_and_survives_garbage(self):
        for secret in ("", "sai"):
            with patch.dict(os.environ, {"P2P_TRACKER_SECRET": secret}):
                with self.assertRaisesRegex(tracker_ctl.ControlError, "P2P_TRACKER_SECRET"):
                    self.stats()
        with socket.create_connection(("127.0.0.1", self.admin.port)) as sock:
            sock.sendall(b"GET / HTTP/1.1\r\n\r\n")
        self.assertEqual(self.stats()["peer_count"], 0)

    def test_full_tracker_still_fits_one_message(self):
        name = "\U0001f600" * 255  # Ký tự tốn chỗ nhất khi ghi JSON
        for i in range(150):
            for j in range(12):
                self.tracker.state.register_peer(f"{i:064x}", f"p{i}_{j}" + "é" * 55, "10.0.0.1", 6881,
                                                 left=1, name=name)
        stats = self.stats()
        self.assertEqual((stats["swarm_count"], stats["peer_count"]), (150, 1800))
        self.assertIn("1300 dòng khác", tracker_ctl.view_peers(stats)[-1])

    def test_views_strip_terminal_control_codes(self):
        self.announce("evil\x1b[2J\r\n")
        stats = self.stats()
        for view in (*tracker_ctl.VIEWS.values(), tracker_ctl.view_dashboard):
            text = "\n".join(view(stats))
            self.assertNotIn("\x1b", text)
            self.assertNotIn("\r", text)
        self.assertIn("evil?[2J??", "\n".join(tracker_ctl.view_peers(stats)))


if __name__ == "__main__":
    unittest.main()
