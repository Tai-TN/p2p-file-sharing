"""
tests/test_stun_client.py — Unit test cho nat/stun_client.py

Tách biệt hoàn toàn với mạng: mock socket, test parse/build logic.
"""

import struct
import socket
import unittest
from unittest.mock import patch, MagicMock, call

from nat.stun_client import (
    _build_binding_request,
    _build_transaction_id,
    _parse_stun_response,
    _stun_request,
    NATType,
    NATInfo,
    STUNClient,
    STUN_MAGIC_COOKIE,
    STUN_BINDING_RESPONSE,
    ATTR_XOR_MAPPED_ADDRESS,
    ATTR_MAPPED_ADDRESS,
    FAMILY_IPV4,
)


def _make_xor_mapped_addr_attr(ip: str, port: int) -> bytes:
    """Tạo XOR-MAPPED-ADDRESS attribute bytes cho test."""
    magic_bytes = struct.pack(">I", STUN_MAGIC_COOKIE)
    x_port = port ^ (STUN_MAGIC_COOKIE >> 16)
    ip_bytes = socket.inet_aton(ip)
    x_ip = bytes(a ^ b for a, b in zip(ip_bytes, magic_bytes))
    attr_value = struct.pack(">BBH", 0, FAMILY_IPV4, x_port) + x_ip
    return struct.pack(">HH", ATTR_XOR_MAPPED_ADDRESS, len(attr_value)) + attr_value


def _make_mapped_addr_attr(ip: str, port: int) -> bytes:
    """Tạo MAPPED-ADDRESS attribute bytes cho test."""
    ip_bytes = socket.inet_aton(ip)
    attr_value = struct.pack(">BBH", 0, FAMILY_IPV4, port) + ip_bytes
    return struct.pack(">HH", ATTR_MAPPED_ADDRESS, len(attr_value)) + attr_value


def _make_stun_response(attributes: bytes, txn_id: bytes = b"\x00" * 12) -> bytes:
    """Tạo STUN Binding Response hoàn chỉnh với txn_id cho sẵn."""
    header = struct.pack(
        ">HHI12s",
        STUN_BINDING_RESPONSE,
        len(attributes),
        STUN_MAGIC_COOKIE,
        txn_id,
    )
    return header + attributes


class TestBuildBindingRequest(unittest.TestCase):
    def test_length_without_change_request(self):
        txn = b"\x01" * 12
        req = _build_binding_request(txn)
        # Header 20 bytes, không có attribute
        self.assertEqual(len(req), 20)
        msg_type, msg_len, magic = struct.unpack(">HHI", req[:8])
        self.assertEqual(msg_type, 0x0001)
        self.assertEqual(msg_len, 0)
        self.assertEqual(magic, STUN_MAGIC_COOKIE)

    def test_with_change_request_adds_attribute(self):
        txn = b"\x02" * 12
        req = _build_binding_request(txn, change_ip=True, change_port=True)
        # Header 20 + attr header 4 + attr value 4 = 28 bytes
        self.assertEqual(len(req), 28)
        msg_type, msg_len = struct.unpack(">HH", req[:4])
        self.assertEqual(msg_type, 0x0001)
        self.assertEqual(msg_len, 8)  # attr header(4) + value(4)

    def test_transaction_id_embedded(self):
        txn = b"\xAB\xCD\xEF" * 4
        req = _build_binding_request(txn)
        _, _, _, embedded_txn = struct.unpack(">HHI12s", req[:20])
        self.assertEqual(embedded_txn, txn)

    def test_change_port_only_flag(self):
        """change_port=True, change_ip=False → flag bit 1 set, bit 2 clear."""
        txn = b"\x00" * 12
        req = _build_binding_request(txn, change_ip=False, change_port=True)
        # 20 header + 4 attr header + 4 attr value = 28
        self.assertEqual(len(req), 28)
        flags = struct.unpack(">I", req[24:28])[0]
        self.assertEqual(flags & 0x02, 0x02)   # port bit set
        self.assertEqual(flags & 0x04, 0x00)   # ip bit clear


class TestParseStunResponse(unittest.TestCase):
    def test_parse_xor_mapped_address(self):
        ip, port = "1.2.3.4", 12345
        txn = b"\x11" * 12
        attrs = _make_xor_mapped_addr_attr(ip, port)
        response = _make_stun_response(attrs, txn_id=txn)
        result = _parse_stun_response(response, txn)
        self.assertIsNotNone(result)
        self.assertEqual(result, (ip, port))

    def test_parse_mapped_address_fallback(self):
        ip, port = "5.6.7.8", 54321
        txn = b"\x22" * 12
        attrs = _make_mapped_addr_attr(ip, port)
        response = _make_stun_response(attrs, txn_id=txn)
        result = _parse_stun_response(response, txn)
        self.assertIsNotNone(result)
        self.assertEqual(result, (ip, port))

    def test_xor_preferred_over_mapped(self):
        """XOR-MAPPED-ADDRESS phải được ưu tiên hơn MAPPED-ADDRESS."""
        txn = b"\x33" * 12
        ip_xor, port_xor = "10.0.0.1", 1111
        ip_map, port_map = "10.0.0.2", 2222
        attrs = _make_mapped_addr_attr(ip_map, port_map) + _make_xor_mapped_addr_attr(ip_xor, port_xor)
        response = _make_stun_response(attrs, txn_id=txn)
        result = _parse_stun_response(response, txn)
        self.assertEqual(result, (ip_xor, port_xor))

    def test_returns_none_on_short_data(self):
        self.assertIsNone(_parse_stun_response(b"\x01\x01\x00\x00", b"\x00" * 12))

    def test_returns_none_on_error_response(self):
        # Type 0x0111 = STUN Binding Error
        txn = b"\x00" * 12
        header = struct.pack(">HHI12s", 0x0111, 0, STUN_MAGIC_COOKIE, txn)
        self.assertIsNone(_parse_stun_response(header, txn))

    def test_returns_none_on_wrong_transaction_id(self):
        """Bug fix: response với transaction ID sai phải bị từ chối."""
        txn_sent = b"\xAA" * 12
        txn_other = b"\xBB" * 12
        attrs = _make_xor_mapped_addr_attr("9.9.9.9", 9999)
        response = _make_stun_response(attrs, txn_id=txn_other)   # response của request khác
        result = _parse_stun_response(response, txn_sent)
        self.assertIsNone(result, "Phải từ chối response có transaction ID không khớp")

    def test_accepts_matching_transaction_id(self):
        """Response với đúng transaction ID phải được chấp nhận."""
        txn = b"\xCC" * 12
        attrs = _make_xor_mapped_addr_attr("203.0.113.1", 5555)
        response = _make_stun_response(attrs, txn_id=txn)
        result = _parse_stun_response(response, txn)
        self.assertIsNotNone(result)
        self.assertEqual(result, ("203.0.113.1", 5555))


class TestNATType(unittest.TestCase):
    def test_can_hole_punch_open(self):
        self.assertTrue(NATType.OPEN.can_hole_punch())

    def test_can_hole_punch_full_cone(self):
        self.assertTrue(NATType.FULL_CONE.can_hole_punch())

    def test_can_hole_punch_restricted(self):
        self.assertTrue(NATType.RESTRICTED_CONE.can_hole_punch())

    def test_can_hole_punch_port_restricted(self):
        self.assertTrue(NATType.PORT_RESTRICTED.can_hole_punch())

    def test_cannot_hole_punch_symmetric(self):
        self.assertFalse(NATType.SYMMETRIC.can_hole_punch())

    def test_cannot_hole_punch_blocked(self):
        self.assertFalse(NATType.BLOCKED.can_hole_punch())


class TestNATInfo(unittest.TestCase):
    def test_is_behind_nat_true(self):
        info = NATInfo("1.2.3.4", 1234, "192.168.1.10", 5678, NATType.FULL_CONE)
        self.assertTrue(info.is_behind_nat())

    def test_is_behind_nat_false(self):
        info = NATInfo("1.2.3.4", 1234, "1.2.3.4", 1234, NATType.OPEN)
        self.assertFalse(info.is_behind_nat())

    def test_endpoint(self):
        info = NATInfo("9.9.9.9", 9999, "192.168.0.1", 1234, NATType.RESTRICTED_CONE)
        self.assertEqual(info.endpoint(), ("9.9.9.9", 9999))


class TestSTUNClientMocked(unittest.TestCase):
    """Test STUNClient logic với mock socket — không cần mạng thật."""

    def _make_response_bytes(self, ip: str, port: int, txn_id: bytes = b"\x00" * 12) -> bytes:
        attrs = _make_xor_mapped_addr_attr(ip, port)
        return _make_stun_response(attrs, txn_id=txn_id)

    @patch("nat.stun_client.socket.socket")
    def test_get_public_endpoint_success(self, mock_socket_class):
        """get_public_endpoint() trả về NATInfo khi STUN server phản hồi."""
        mock_sock = MagicMock()
        mock_socket_class.return_value.__enter__ = MagicMock(return_value=mock_sock)
        mock_socket_class.return_value.__exit__ = MagicMock(return_value=False)
        mock_sock.getsockname.return_value = ("0.0.0.0", 44444)

        # _stun_request tạo transaction_id ngẫu nhiên bên trong → mock toàn bộ _stun_request
        client = STUNClient(stun_servers=[("fake.stun.test", 19302)])
        with patch("nat.stun_client._stun_request", return_value=("203.0.113.5", 44444)):
            with patch.object(STUNClient, "_get_local_ip", return_value="10.0.0.1"):
                info = client.get_public_endpoint()

        self.assertIsNotNone(info)
        self.assertEqual(info.public_ip, "203.0.113.5")
        self.assertEqual(info.public_port, 44444)
        self.assertEqual(info.nat_type, NATType.UNKNOWN)

    @patch("nat.stun_client.socket.socket")
    def test_get_public_endpoint_all_fail(self, mock_socket_class):
        """get_public_endpoint() trả về None khi mọi server đều timeout."""
        mock_sock = MagicMock()
        mock_socket_class.return_value.__enter__ = MagicMock(return_value=mock_sock)
        mock_socket_class.return_value.__exit__ = MagicMock(return_value=False)
        mock_sock.getsockname.return_value = ("0.0.0.0", 11111)

        client = STUNClient(stun_servers=[("fake.stun.test", 19302)])
        with patch("nat.stun_client._stun_request", return_value=None):
            with patch.object(STUNClient, "_get_local_ip", return_value="10.0.0.1"):
                info = client.get_public_endpoint()

        self.assertIsNone(info)

    @patch("nat.stun_client.socket.socket")
    def test_get_public_endpoint_tries_fallback_server(self, mock_socket_class):
        """Nếu server đầu thất bại, thử server dự phòng."""
        mock_sock = MagicMock()
        mock_socket_class.return_value.__enter__ = MagicMock(return_value=mock_sock)
        mock_socket_class.return_value.__exit__ = MagicMock(return_value=False)
        mock_sock.getsockname.return_value = ("0.0.0.0", 5000)

        servers = [("server1.test", 19302), ("server2.test", 3478)]
        client = STUNClient(stun_servers=servers)
        # server1 → None, server2 → thành công
        with patch("nat.stun_client._stun_request", side_effect=[None, ("1.1.1.1", 5000)]):
            with patch.object(STUNClient, "_get_local_ip", return_value="192.168.0.1"):
                info = client.get_public_endpoint()

        self.assertIsNotNone(info)
        self.assertEqual(info.public_ip, "1.1.1.1")


class TestRunNATTests(unittest.TestCase):
    """
    Test thuật toán 4-test phân loại NAT type trong _run_nat_tests().
    Mock _stun_request để mô phỏng từng kịch bản NAT mà không cần mạng.
    """

    def _make_client(self):
        """Tạo STUNClient với 2 server khác tên để Test 3 hoạt động."""
        return STUNClient(
            stun_servers=[("stun1.test", 19302), ("stun2.test", 3478)],
            timeout=1.0,
        )

    def _run(self, side_effects):
        """Chạy _run_nat_tests với danh sách kết quả mock cho _stun_request."""
        client = self._make_client()
        mock_sock = MagicMock()
        with patch("nat.stun_client._stun_request", side_effect=side_effects):
            return client._run_nat_tests(mock_sock, local_ip="192.168.1.10")

    # ── Test 1 thất bại → BLOCKED ─────────────────────────────────────── #
    def test_blocked_when_all_servers_fail(self):
        """Test 1: tất cả server không phản hồi → BLOCKED."""
        nat_type, ip, port = self._run([None, None, None, None])
        self.assertEqual(nat_type, NATType.BLOCKED)
        self.assertIsNone(ip)

    def test_blocked_uses_fallback_server_first(self):
        """Test 1: server chính fail, server dự phòng cũng fail → BLOCKED."""
        nat_type, _, _ = self._run([None, None])
        self.assertEqual(nat_type, NATType.BLOCKED)

    # ── Public IP == Local IP → OPEN ──────────────────────────────────── #
    def test_open_when_public_equals_local(self):
        """Test 1: public IP trùng local IP → OPEN (không có NAT)."""
        # local_ip="192.168.1.10" nhưng STUN trả về cùng IP → OPEN
        nat_type, ip, port = self._run([("192.168.1.10", 12345)])
        self.assertEqual(nat_type, NATType.OPEN)
        self.assertEqual(ip, "192.168.1.10")
        self.assertEqual(port, 12345)

    # ── Test 2 thành công → FULL_CONE ─────────────────────────────────── #
    def test_full_cone_when_test2_succeeds(self):
        """Test 1 OK (public != local) + Test 2 (CHANGE_REQUEST) OK → FULL_CONE."""
        nat_type, ip, port = self._run([
            ("1.2.3.4", 10000),   # Test 1: thành công
            ("1.2.3.4", 10000),   # Test 2: CHANGE_REQUEST → server phản hồi → Full Cone
        ])
        self.assertEqual(nat_type, NATType.FULL_CONE)
        self.assertEqual(ip, "1.2.3.4")

    # ── Test 2 fail + Test 3 port khác → SYMMETRIC ────────────────────── #
    def test_symmetric_when_ports_differ(self):
        """Test 1 OK + Test 2 fail + Test 3 (alt server) trả về port khác → SYMMETRIC."""
        nat_type, ip, port = self._run([
            ("5.5.5.5", 1000),    # Test 1: thành công, port=1000
            None,                  # Test 2: CHANGE_REQUEST fail
            ("5.5.5.5", 2000),    # Test 3: alt server → port khác (2000 != 1000) → Symmetric
        ])
        self.assertEqual(nat_type, NATType.SYMMETRIC)

    # ── Test 2 fail + Test 3 port giống + Test 4 OK → RESTRICTED_CONE ── #
    def test_restricted_cone_when_test4_succeeds(self):
        """Test 1 OK + Test 2 fail + Test 3 port giống + Test 4 OK → RESTRICTED_CONE."""
        nat_type, ip, port = self._run([
            ("6.6.6.6", 3000),    # Test 1
            None,                  # Test 2: fail
            ("6.6.6.6", 3000),    # Test 3: cùng port → không phải Symmetric
            ("6.6.6.6", 3000),    # Test 4: CHANGE_REQUEST(port only) → server trả lời → Restricted
        ])
        self.assertEqual(nat_type, NATType.RESTRICTED_CONE)

    # ── Test 2 fail + Test 3 port giống + Test 4 fail → PORT_RESTRICTED ─ #
    def test_port_restricted_when_test4_fails(self):
        """Test 1 OK + Test 2 fail + Test 3 port giống + Test 4 fail → PORT_RESTRICTED."""
        nat_type, ip, port = self._run([
            ("7.7.7.7", 4000),    # Test 1
            None,                  # Test 2: fail
            ("7.7.7.7", 4000),    # Test 3: cùng port → không phải Symmetric
            None,                  # Test 4: fail → Port-Restricted
        ])
        self.assertEqual(nat_type, NATType.PORT_RESTRICTED)

    # ── Test 2 fail + Test 3 fail (alt server timeout) + Test 4 OK ────── #
    def test_restricted_cone_when_test3_unavailable(self):
        """Test 3 timeout nhưng Test 4 OK → RESTRICTED_CONE (không đủ thông tin kết luận Symmetric)."""
        nat_type, _, _ = self._run([
            ("8.8.8.8", 5000),    # Test 1
            None,                  # Test 2: fail
            None,                  # Test 3: alt server cũng timeout
            ("8.8.8.8", 5000),    # Test 4: OK → Restricted Cone
        ])
        self.assertEqual(nat_type, NATType.RESTRICTED_CONE)

    def test_symmetric_when_public_ips_differ(self):
        """Test 3 trả về public IP khác (CGNAT đa IP) → SYMMETRIC."""
        nat_type, _, _ = self._run([
            ("5.5.5.5", 1000),
            None,
            ("5.5.5.6", 1000),
        ])
        self.assertEqual(nat_type, NATType.SYMMETRIC)


class TestStunRequestChangeValidation(unittest.TestCase):
    """Kiểm tra _stun_request xác minh địa chỉ nguồn phản hồi khi bật CHANGE_REQUEST."""

    @staticmethod
    def _build_reply_for(request_bytes: bytes, mapped_ip: str, mapped_port: int) -> bytes:
        """Tạo STUN Binding Response khớp đúng transaction ID của request."""
        txn_id = request_bytes[8:20]
        return _make_stun_response(_make_xor_mapped_addr_attr(mapped_ip, mapped_port), txn_id=txn_id)

    def test_change_ip_rejects_reply_from_same_ip(self):
        """Server RFC 5389 bỏ qua CHANGE_REQUEST và trả từ cùng IP:port → phải trả None ngay."""
        sent = []
        mock_sock = MagicMock()

        def fake_sendto(data, addr):
            sent.append((data, addr))
            return len(data)

        def fake_recvfrom(_bufsize):
            req, addr = sent[-1]
            return self._build_reply_for(req, "115.76.54.203", 16141), addr

        mock_sock.sendto.side_effect = fake_sendto
        mock_sock.recvfrom.side_effect = fake_recvfrom

        with patch("nat.stun_client.socket.gethostbyname", return_value="142.250.21.127"):
            result = _stun_request(
                mock_sock, "stun.l.google.com", 19302,
                change_ip=True, change_port=True, timeout=0.5,
            )

        self.assertIsNone(result)
        self.assertEqual(len(sent), 1, "Không lặp lại 3 lần khi server rõ ràng không đổi IP")

    def test_change_port_rejects_reply_from_same_port(self):
        """Server trả từ cùng port khi yêu cầu change_port=True → phải trả None ngay."""
        sent = []
        mock_sock = MagicMock()
        mock_sock.sendto.side_effect = lambda data, addr: sent.append((data, addr)) or len(data)
        mock_sock.recvfrom.side_effect = lambda _: (
            self._build_reply_for(sent[-1][0], "116.110.166.194", 6881),
            ("142.250.21.127", 19302),
        )

        with patch("nat.stun_client.socket.gethostbyname", return_value="142.250.21.127"):
            result = _stun_request(
                mock_sock, "stun.l.google.com", 19302,
                change_ip=False, change_port=True, timeout=0.5,
            )

        self.assertIsNone(result)
        self.assertEqual(len(sent), 1)

    def test_change_ip_and_port_accepts_reply_from_different_endpoint(self):
        """Server hỗ trợ RFC 3489 trả từ IP và port khác → chấp nhận kết quả."""
        sent = []
        mock_sock = MagicMock()
        mock_sock.sendto.side_effect = lambda data, addr: sent.append((data, addr)) or len(data)
        mock_sock.recvfrom.side_effect = lambda _: (
            self._build_reply_for(sent[-1][0], "116.110.166.194", 6881),
            ("198.51.100.2", 3479),
        )

        with patch("nat.stun_client.socket.gethostbyname", return_value="198.51.100.1"):
            result = _stun_request(
                mock_sock, "stun.rfc3489.test", 3478,
                change_ip=True, change_port=True, timeout=0.5,
            )

        self.assertEqual(result, ("116.110.166.194", 6881))

    def test_change_port_only_accepts_reply_from_different_port(self):
        """Server hỗ trợ đổi port trả từ cùng IP nhưng port khác → chấp nhận kết quả."""
        sent = []
        mock_sock = MagicMock()
        mock_sock.sendto.side_effect = lambda data, addr: sent.append((data, addr)) or len(data)
        mock_sock.recvfrom.side_effect = lambda _: (
            self._build_reply_for(sent[-1][0], "116.110.166.194", 6881),
            ("198.51.100.1", 3479),
        )

        with patch("nat.stun_client.socket.gethostbyname", return_value="198.51.100.1"):
            result = _stun_request(
                mock_sock, "stun.rfc3489.test", 3478,
                change_ip=False, change_port=True, timeout=0.5,
            )

        self.assertEqual(result, ("116.110.166.194", 6881))

    def test_symmetric_detected_when_rfc5389_server_ignores_change_request(self):
        """Mô phỏng STUN RFC 5389 thật (trả cùng IP:port cho CHANGE_REQUEST) + NAT đổi port → SYMMETRIC."""
        dns = {"stun1.test": "198.51.100.1", "stun2.test": "198.51.100.2"}
        port_by_server = {"198.51.100.1": 16141, "198.51.100.2": 22840}
        sent = []
        mock_sock = MagicMock()
        mock_sock.sendto.side_effect = lambda data, addr: sent.append((data, addr)) or len(data)

        def fake_recvfrom(_bufsize):
            req, (ip, port) = sent[-1]
            # Server RFC 5389 bỏ qua CHANGE_REQUEST, luôn trả từ đúng (ip, port) nhận được
            return self._build_reply_for(req, "115.76.54.203", port_by_server[ip]), (ip, port)

        mock_sock.recvfrom.side_effect = fake_recvfrom

        client = STUNClient(stun_servers=[("stun1.test", 19302), ("stun2.test", 3478)], timeout=0.5)
        with patch("nat.stun_client.socket.gethostbyname", side_effect=dns.get):
            nat_type, pub_ip, pub_port = client._run_nat_tests(mock_sock, local_ip="192.168.2.56")

        self.assertEqual(nat_type, NATType.SYMMETRIC)
        self.assertEqual((pub_ip, pub_port), ("115.76.54.203", 16141))

    def test_test3_skips_alt_server_with_same_resolved_ip(self):
        """Test 3 phải bỏ qua server dự phòng cùng IP với Test 1 để vẫn phát hiện Symmetric NAT."""
        dns = {
            "stun.l.google.com": "74.125.250.129",
            "stun1.l.google.com": "74.125.250.129",
            "stun.cloudflare.com": "162.159.207.0",
        }
        port_by_ip = {"74.125.250.129": 16141, "162.159.207.0": 22840}
        sent = []
        mock_sock = MagicMock()
        mock_sock.sendto.side_effect = lambda data, addr: sent.append((data, addr)) or len(data)
        mock_sock.recvfrom.side_effect = lambda _: (
            self._build_reply_for(sent[-1][0], "115.76.54.203", port_by_ip[sent[-1][1][0]]),
            sent[-1][1],
        )

        client = STUNClient(
            stun_servers=[
                ("stun.l.google.com", 19302),
                ("stun1.l.google.com", 19302),
                ("stun.cloudflare.com", 3478),
            ],
            timeout=0.5,
        )
        with patch("nat.stun_client.socket.gethostbyname", side_effect=dns.get):
            nat_type, pub_ip, pub_port = client._run_nat_tests(mock_sock, local_ip="192.168.1.13")

        self.assertEqual(nat_type, NATType.SYMMETRIC)
        self.assertEqual((pub_ip, pub_port), ("115.76.54.203", 16141))

    def test_gather_candidates_skips_duplicate_resolved_ip(self):
        """gather_candidates() không gửi trùng STUN tới server khác tên miền nhưng cùng IP."""
        dns = {
            "stun.l.google.com": "74.125.250.129",
            "stun1.l.google.com": "74.125.250.129",
            "stun.cloudflare.com": "162.159.207.0",
        }
        mock_sock = MagicMock()
        mock_sock.getsockname.return_value = ("0.0.0.0", 50000)

        client = STUNClient(
            stun_servers=[
                ("stun.l.google.com", 19302),
                ("stun1.l.google.com", 19302),
                ("stun.cloudflare.com", 3478),
            ],
            timeout=0.5,
        )
        client.last_server = ("stun.l.google.com", 19302)
        primary = NATInfo("115.76.54.203", 16141, "192.168.1.13", 50000, NATType.UNKNOWN)
        queried_hosts = []

        def fake_stun_request(_sock, host, _port, **_kwargs):
            queried_hosts.append(host)
            return ("115.76.54.203", 22840)

        with patch("nat.stun_client.socket.gethostbyname", side_effect=dns.get), \
             patch("nat.stun_client._stun_request", side_effect=fake_stun_request):
            candidates = client.gather_candidates(mock_sock, primary)

        self.assertEqual(queried_hosts, ["stun.cloudflare.com"])
        self.assertEqual(
            [(c["ip"], c["port"]) for c in candidates],
            [("192.168.1.13", 50000), ("115.76.54.203", 16141), ("115.76.54.203", 22840)],
        )

    def test_returns_unknown_when_all_servers_ignore_change_request(self):
        """Không kết luận nhầm PORT_RESTRICTED khi mọi STUN server đều bỏ qua CHANGE_REQUEST."""
        dns = {"google.test": "198.51.100.1", "cloudflare.test": "198.51.100.2"}
        sent = []
        mock_sock = MagicMock()
        mock_sock.sendto.side_effect = lambda data, addr: sent.append((data, addr)) or len(data)
        mock_sock.recvfrom.side_effect = lambda _: (
            self._build_reply_for(sent[-1][0], "116.110.166.194", 45079),
            sent[-1][1],
        )

        client = STUNClient(
            stun_servers=[("google.test", 19302), ("cloudflare.test", 3478)],
            timeout=0.5,
        )
        with patch("nat.stun_client.socket.gethostbyname", side_effect=dns.get):
            nat_type, pub_ip, pub_port = client._run_nat_tests(mock_sock, local_ip="192.168.1.13")

        self.assertEqual(nat_type, NATType.UNKNOWN)
        self.assertEqual((pub_ip, pub_port), ("116.110.166.194", 45079))

    def test_falls_back_to_rfc3489_server_for_change_request(self):
        """Khi server đầu bỏ qua CHANGE_REQUEST, chuyển sang server hỗ trợ để phân loại Restricted Cone."""
        dns = {"google.test": "198.51.100.1", "rfc3489.test": "198.51.100.2"}
        sent = []
        mock_sock = MagicMock()
        mock_sock.sendto.side_effect = lambda data, addr: sent.append((data, addr)) or len(data)

        def fake_recvfrom(_bufsize):
            req, (ip, port) = sent[-1]
            flags = struct.unpack(">I", req[24:28])[0] if len(req) >= 28 else 0
            if ip == "198.51.100.1":
                # Server RFC 5389 bỏ qua CHANGE_REQUEST
                return self._build_reply_for(req, "116.110.166.194", 45079), (ip, port)
            # Server RFC 3489: Test 2 (change IP+port) bị NAT chặn (timeout); Test 4 (change port) qua được
            if flags & 0x04:
                raise socket.timeout("NAT dropped reply from alt IP")
            if flags & 0x02:
                return self._build_reply_for(req, "116.110.166.194", 45079), (ip, 3479)
            return self._build_reply_for(req, "116.110.166.194", 45079), (ip, port)

        mock_sock.recvfrom.side_effect = fake_recvfrom
        client = STUNClient(
            stun_servers=[("google.test", 19302), ("rfc3489.test", 3478)],
            timeout=0.1,
        )
        with patch("nat.stun_client.socket.gethostbyname", side_effect=dns.get):
            nat_type, pub_ip, pub_port = client._run_nat_tests(mock_sock, local_ip="192.168.1.13")

        self.assertEqual(nat_type, NATType.RESTRICTED_CONE)
        self.assertEqual((pub_ip, pub_port), ("116.110.166.194", 45079))

    def test_falls_back_to_rfc3489_server_detects_full_cone(self):
        """Khi server đầu bỏ qua CHANGE_REQUEST, server dự phòng hỗ trợ CHANGE_REQUEST phát hiện FULL_CONE."""
        dns = {"google.test": "198.51.100.1", "rfc3489.test": "198.51.100.2"}
        sent = []
        mock_sock = MagicMock()
        mock_sock.sendto.side_effect = lambda data, addr: sent.append((data, addr)) or len(data)

        def fake_recvfrom(_bufsize):
            req, (ip, port) = sent[-1]
            flags = struct.unpack(">I", req[24:28])[0] if len(req) >= 28 else 0
            if ip == "198.51.100.1":
                return self._build_reply_for(req, "116.110.166.194", 45079), (ip, port)
            if (flags & 0x06) == 0x06:
                return self._build_reply_for(req, "116.110.166.194", 45079), ("198.51.100.3", 3479)
            return self._build_reply_for(req, "116.110.166.194", 45079), (ip, port)

        mock_sock.recvfrom.side_effect = fake_recvfrom
        client = STUNClient(
            stun_servers=[("google.test", 19302), ("rfc3489.test", 3478)],
            timeout=0.1,
        )
        with patch("nat.stun_client.socket.gethostbyname", side_effect=dns.get):
            nat_type, pub_ip, pub_port = client._run_nat_tests(mock_sock, local_ip="192.168.1.13")

        self.assertEqual(nat_type, NATType.FULL_CONE)
        self.assertEqual((pub_ip, pub_port), ("116.110.166.194", 45079))


if __name__ == "__main__":
    unittest.main(verbosity=2)

