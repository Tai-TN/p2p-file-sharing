"""
tests/test_hole_punch.py — Unit test cho nat/hole_punch.py.

Kiểm tra:
- Khả năng đục lỗ UDP 2 chiều giữa 2 puncher trên localhost.
- Xử lý timeout khi đối phương không phản hồi.
- HolePunchManager điều phối signal và TCP callback.
"""

import time
import socket
import unittest
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import Mock, patch

from nat.hole_punch import (UDPHolePuncher, HolePunchManager, PROBE_PREFIX, ACK_PREFIX,
                            build_punch_packet, parse_punch_packet)
from protocol.secure import new_keypair
from peer.client import P2PClient
from peer.transfer_engine import TransferEngine
from nat.stun_client import STUNClient, NATInfo, NATType


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestHolePunch(unittest.TestCase):

    def test_tcp_workers_do_not_assume_udp_punch_opens_tcp(self):
        pm = SimpleNamespace(metainfo={"info_hash": "sample"}, target_file_path="/tmp/sample")
        signal = SimpleNamespace(is_connected=True, request_punch=Mock(return_value=True))
        engine = TransferEngine("leecher", "127.0.0.1", 8000, 6882, pm,
                                signal_channel=signal)
        peer = {"peer_id": "seeder", "ip": "203.0.113.2", "port": 6881,
                "udp_port": 28410}
        with patch.object(engine, "_connect_and_handshake", return_value=None):
            with ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(lambda _: engine._update_peer_connections([peer]), range(4)))
            engine._update_peer_connections([peer])
        signal.request_punch.assert_not_called()

    def test_duplicate_punch_signals_start_one_worker(self):
        client = P2PClient(peer_id="seeder", advertise_ip="127.0.0.1")
        entered = threading.Event()
        release = threading.Event()

        def slow_punch(_):
            entered.set()
            release.wait(timeout=2.0)
            return {"udp_success": False}

        msg = {"peer_id": "leecher", "ip": "203.0.113.2", "udp_port": 28410,
               "tcp_port": 6882}
        with patch.object(client._hole_punch_mgr, "handle_punch_signal",
                          side_effect=slow_punch) as punch:
            client._on_punch_signal(msg)
            self.assertTrue(entered.wait(timeout=1.0))
            client._on_punch_signal(msg)
            release.set()
            punch.assert_called_once_with(msg)

    def test_punch_packet_format(self):
        _, pub = new_keypair()
        packet = build_punch_packet(PROBE_PREFIX, "peer_A-1", pub)
        self.assertEqual(parse_punch_packet(packet), (True, "peer_A-1", pub))
        self.assertEqual(parse_punch_packet(build_punch_packet(ACK_PREFIX, "b", pub)),
                         (False, "b", pub))
        for bad in (PROBE_PREFIX + b"peer_A",                     # kiểu cũ
                    PROBE_PREFIX + b"peer_A:" + b"A" * 44,        # 33 byte sau giải mã
                    PROBE_PREFIX + b"pe:er:" + pub.encode(),      # peer_id có ':'
                    PROBE_PREFIX + b":" + pub.encode(),           # thiếu peer_id
                    b"P2PF" + bytes(30)):
            self.assertIsNone(parse_punch_packet(bad), bad)

    def test_punch_ignores_changed_pubkey(self):
        """Trong một lần đục lỗ chỉ giữ khóa công khai đầu tiên của đối phương."""
        import queue

        class SendSocket:
            def gettimeout(self):
                return 0.2

            def sendto(self, data, address):
                pass

        first, second = new_keypair()[1], new_keypair()[1]
        inbox = queue.Queue()
        addr = ("203.0.113.2", 40002)
        inbox.put((build_punch_packet(PROBE_PREFIX, "peer_B", first), addr))
        inbox.put((build_punch_packet(ACK_PREFIX, "peer_B", second), addr))  # khóa khác: bỏ
        inbox.put((build_punch_packet(ACK_PREFIX, "peer_B", first), addr))
        puncher = UDPHolePuncher(6881, "peer_A", shared_socket=SendSocket(), incoming=inbox)
        ok, _ = puncher.punch("203.0.113.2", 40002, "peer_B", 1.0)
        self.assertTrue(ok)
        self.assertEqual(puncher.last_peer_pubkey, first)

    def test_constants(self):
        self.assertTrue(PROBE_PREFIX.startswith(b"P2P_PUNCH:"))
        self.assertTrue(ACK_PREFIX.startswith(b"P2P_ACK:"))

    def test_udp_hole_punch_two_peers_success(self):
        """Mô phỏng 2 peer cùng đục lỗ UDP tới nhau."""
        port_a = _free_udp_port()
        port_b = _free_udp_port()

        puncher_a = UDPHolePuncher(local_port=port_a, my_peer_id="peer_A")
        puncher_b = UDPHolePuncher(local_port=port_b, my_peer_id="peer_B")

        res_a = {}
        res_b = {}

        def run_a():
            ok, sock = puncher_a.punch(remote_ip="127.0.0.1", remote_udp_port=port_b, remote_peer_id="peer_B", timeout=2.0)
            res_a["ok"] = ok
            if sock:
                sock.close()

        def run_b():
            ok, sock = puncher_b.punch(remote_ip="127.0.0.1", remote_udp_port=port_a, remote_peer_id="peer_A", timeout=2.0)
            res_b["ok"] = ok
            if sock:
                sock.close()

        t1 = threading.Thread(target=run_a)
        t2 = threading.Thread(target=run_b)
        t1.start()
        t2.start()
        t1.join(timeout=3.0)
        t2.join(timeout=3.0)

        self.assertTrue(res_a.get("ok"), "Peer A phải đục lỗ thành công")
        self.assertTrue(res_b.get("ok"), "Peer B phải đục lỗ thành công")

    def test_udp_hole_punch_timeout(self):
        """Nếu đối phương không online, puncher phải kết thúc và trả về False sau timeout."""
        unused_port = _free_udp_port()
        local_port = _free_udp_port()

        puncher = UDPHolePuncher(local_port=local_port, my_peer_id="peer_alone")
        t0 = time.time()
        ok, sock = puncher.punch(remote_ip="127.0.0.1", remote_udp_port=unused_port, timeout=0.3)
        elapsed = time.time() - t0

        self.assertFalse(ok)
        self.assertIsNone(sock)
        self.assertGreaterEqual(elapsed, 0.25)

    def test_stun_and_punch_reuse_same_udp_socket(self):
        """Endpoint công bố qua STUN phải thuộc socket vẫn mở khi đục lỗ."""
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock_a, \
             socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock_b:
            sock_a.bind(("127.0.0.1", 0))
            sock_b.bind(("127.0.0.1", 0))
            port_a = sock_a.getsockname()[1]
            port_b = sock_b.getsockname()[1]
            stun_a = STUNClient(stun_servers=[("127.0.0.1", 3478)])
            with patch("nat.stun_client._stun_request", return_value=("127.0.0.1", port_a)):
                endpoint = stun_a.get_public_endpoint(sock_a)
            self.assertEqual(endpoint.public_port, port_a)
            self.assertGreaterEqual(sock_a.fileno(), 0)

            mgr_a = HolePunchManager("peer_A", port_a)
            mgr_b = HolePunchManager("peer_B", port_b)
            mgr_a.set_socket(sock_a)
            mgr_b.set_socket(sock_b)
            try:
                with ThreadPoolExecutor(max_workers=2) as pool:
                    future_a = pool.submit(mgr_a.handle_punch_signal,
                        {"peer_id": "peer_B", "ip": "127.0.0.1", "udp_port": port_b})
                    future_b = pool.submit(mgr_b.handle_punch_signal,
                        {"peer_id": "peer_A", "ip": "127.0.0.1", "udp_port": port_a})
                    self.assertTrue(future_a.result(timeout=4)["udp_success"])
                    self.assertTrue(future_b.result(timeout=4)["udp_success"])
                self.assertEqual(sock_a.getsockname()[1], endpoint.public_port)
                # Hai bên có khóa phiên khớp nhau: A mã hóa thì B giải được
                session_a = mgr_a.get_session(mgr_a.get_endpoint("peer_B"))
                session_b = mgr_b.get_session(mgr_b.get_endpoint("peer_A"))
                self.assertIsNotNone(session_a)
                self.assertIsNotNone(session_b)
                header = bytes(21)
                self.assertEqual(session_b.open(header, session_a.seal(header, b"hi")), b"hi")
            finally:
                mgr_a.close()
                mgr_b.close()

    def test_shared_socket_answers_probe_while_idle(self):
        """Seeder phải đọc và ACK probe cả khi chưa nhận PUNCH_SIGNAL."""
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as seeder_sock, \
             socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as leecher_sock:
            seeder_sock.bind(("127.0.0.1", 0))
            leecher_sock.bind(("127.0.0.1", 0))
            leecher_sock.settimeout(1.0)
            mgr = HolePunchManager("seeder", seeder_sock.getsockname()[1])
            mgr.set_socket(seeder_sock)
            try:
                # Gói kiểu cũ (không có pubkey) bị bỏ qua: không trả ACK
                leecher_sock.sendto(PROBE_PREFIX + b"leecher", seeder_sock.getsockname())
                leecher_sock.settimeout(0.4)
                with self.assertRaises(socket.timeout):
                    leecher_sock.recvfrom(512)
                leecher_sock.settimeout(1.0)
                probe = build_punch_packet(PROBE_PREFIX, "leecher", new_keypair()[1])
                leecher_sock.sendto(probe, seeder_sock.getsockname())
                data, addr = leecher_sock.recvfrom(512)
                self.assertEqual(data, build_punch_packet(ACK_PREFIX, "seeder", mgr.udp_pubkey))
                self.assertEqual(addr[1], seeder_sock.getsockname()[1])
            finally:
                mgr.close()

    def test_last_packet_time_is_kept_until_endpoint_is_forgotten(self):
        socks = [socket.socket(socket.AF_INET, socket.SOCK_DGRAM) for _ in range(3)]
        for sock in socks:
            sock.bind(("127.0.0.1", 0))
        (sock_a, sock_b, stranger), ports = socks, [sock.getsockname()[1] for sock in socks]
        mgr_a, mgr_b = HolePunchManager("peer_A", ports[0]), HolePunchManager("peer_B", ports[1])
        mgr_a.set_socket(sock_a)
        mgr_b.set_socket(sock_b)
        try:
            self.assertEqual(mgr_a.last_heard("peer_B"), float("-inf"))
            with ThreadPoolExecutor(max_workers=2) as pool:
                pool.submit(mgr_b.handle_punch_signal,
                            {"peer_id": "peer_A", "ip": "127.0.0.1", "udp_port": ports[0]})
                self.assertTrue(mgr_a.handle_punch_signal(
                    {"peer_id": "peer_B", "ip": "127.0.0.1", "udp_port": ports[1]})["udp_success"])
            time.sleep(0.1)  # nhận nốt các gói probe/ACK còn sót
            punched = mgr_a.last_heard("peer_B")
            self.assertLess(time.monotonic() - punched, 2.0)
            stranger.sendto(b"data", ("127.0.0.1", ports[0]))
            time.sleep(0.1)
            self.assertEqual(mgr_a.last_heard("peer_B"), punched)
            sock_b.sendto(b"data", ("127.0.0.1", ports[0]))
            time.sleep(0.1)
            self.assertGreater(mgr_a.last_heard("peer_B"), punched)
            mgr_a.forget_endpoint("peer_B")
            self.assertIsNone(mgr_a.get_endpoint("peer_B"))
            self.assertEqual(mgr_a.last_heard("peer_B"), float("-inf"))
            mgr_a.forget_endpoint("peer_B")  # gọi thừa không lỗi
        finally:
            mgr_a.close()
            mgr_b.close()
            stranger.close()

    def test_receive_loop_survives_port_unreachable(self):
        """Windows báo ICMP port unreachable bằng ConnectionResetError ngay ở recvfrom."""
        class WindowsSocket:
            def __init__(self):
                self.received = [ConnectionResetError(10054, "reset"),
                                 (build_punch_packet(PROBE_PREFIX, "peer_B", new_keypair()[1]),
                                  ("127.0.0.1", 5000))]
                self.sent = []

            def recvfrom(self, _size):
                if not self.received:
                    time.sleep(0.01)
                    raise socket.timeout
                item = self.received.pop(0)
                if isinstance(item, Exception):
                    raise item
                return item

            def sendto(self, data, address):
                self.sent.append((data, address))

            def settimeout(self, _seconds):
                pass

            def fileno(self):
                return 3

            def close(self):
                pass

        sock, mgr = WindowsSocket(), HolePunchManager("peer_A", 0)
        mgr.set_socket(sock)
        try:
            time.sleep(0.3)
            self.assertEqual(sock.sent, [(build_punch_packet(ACK_PREFIX, "peer_A", mgr.udp_pubkey),
                                         ("127.0.0.1", 5000))])
        finally:
            mgr.close()

    def test_punching_again_continues_the_same_encrypted_session(self):
        """Khóa hai bên không đổi: đếm lại từ 0 là dùng lại nonce AES-GCM, và bên kia bỏ gói vì tưởng phát lại."""
        a, b, addr = HolePunchManager("a", 0), HolePunchManager("b", 0), ("127.0.0.1", 5000)
        header = bytes(21)
        self.assertTrue(a._store_session("b", addr, b.udp_pubkey) and b._store_session("a", addr, a.udp_pubkey))
        first = [a.get_session(addr).seal(header, b"x") for _ in range(1500)]
        for body in first:
            b.get_session(addr).open(header, body)
        a.forget_endpoint("b")
        self.assertIsNone(a.get_session(addr))
        a._store_session("b", ("127.0.0.1", 5001), b.udp_pubkey)  # chỉ một bên đục lại
        again = a.get_session(("127.0.0.1", 5001)).seal(header, b"y")
        self.assertEqual(int.from_bytes(again[:8], "big"), len(first))
        self.assertEqual(b.get_session(addr).open(header, again), b"y")
        a._store_session("b", addr, new_keypair()[1])  # máy kia mở lại app: khóa mới, phiên mới
        self.assertEqual(a.get_session(addr).seal(header, b"z")[:8], bytes(8))

    def test_client_keeps_stun_socket_until_stop(self):
        client = P2PClient(peer_id="socket-owner", listen_port=0)

        def fake_stun(stun, udp_sock):
            port = udp_sock.getsockname()[1]
            return NATInfo("127.0.0.1", port, "127.0.0.1", port, NATType.OPEN)

        with patch.object(client.node, "start_listening"), \
             patch.object(client.node, "stop"), \
             patch.object(STUNClient, "get_public_endpoint", autospec=True,
                          side_effect=fake_stun), \
             patch("peer.client.TrackerSignalChannel") as channel_class:
            channel_class.return_value.start.return_value = True
            client.start()
            udp_sock = client._hole_punch_mgr._shared_socket
            self.assertIsNotNone(udp_sock)
            self.assertEqual(udp_sock.getsockname()[1], client.nat_info.public_port)
            self.assertGreaterEqual(udp_sock.fileno(), 0)
            client.stop()
            self.assertEqual(udp_sock.fileno(), -1)

    def test_hole_punch_manager_coordination(self):
        """HolePunchManager gọi callback và xử lý signal đúng."""
        port = _free_udp_port()
        mgr = HolePunchManager(my_peer_id="peer_mgr", local_port=port)

        tcp_callback_called = []

        def mock_tcp_connect(ip, port, peer_id):
            tcp_callback_called.append((ip, port, peer_id))
            return True

        signal_msg = {
            "peer_id": "target_peer",
            "ip": "127.0.0.1",
            "udp_port": 0,       # Không có UDP
            "tcp_port": 6881,
        }

        res = mgr.handle_punch_signal(signal_msg, connect_tcp_callback=mock_tcp_connect)
        self.assertEqual(res["peer_id"], "target_peer")
        self.assertTrue(res["tcp_connected"])
        self.assertEqual(len(tcp_callback_called), 1)
        self.assertEqual(tcp_callback_called[0], ("127.0.0.1", 6881, "target_peer"))

    def test_handle_punch_signal_does_not_hold_socket_lock(self):
        """handle_punch_signal không được giữ _socket_lock trong lúc punch() đang chạy."""
        mgr = HolePunchManager(my_peer_id="peer_lock", local_port=_free_udp_port())
        lock_free = {}

        def fake_punch(**_kwargs):
            acquired = mgr._socket_lock.acquire(blocking=False)
            lock_free["acquired"] = acquired
            if acquired:
                mgr._socket_lock.release()
            return False, None

        with patch.object(mgr.puncher, "punch", side_effect=fake_punch):
            mgr.handle_punch_signal({"peer_id": "remote", "ip": "127.0.0.1", "udp_port": 9999})
        self.assertTrue(lock_free.get("acquired"))


if __name__ == "__main__":
    unittest.main(verbosity=2)

