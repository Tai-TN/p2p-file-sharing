import base64
import socket
import struct
import unittest
from unittest.mock import Mock

from peer.transfer_engine import TransferEngine
from protocol.messages import (
    BINARY_PIECE_TAG,
    MAX_MESSAGE_BYTES,
    MessageType,
    create_announce_msg,
    create_choke_msg,
    create_interested_msg,
    create_not_interested_msg,
    create_piece_msg,
    create_unchoke_msg,
    enable_tcp_nodelay,
    recv_msg,
    send_msg,
)


class TestChokingMessages(unittest.TestCase):
    def test_control_messages_have_expected_types(self):
        self.assertEqual(create_choke_msg(), {"type": MessageType.CHOKE.value})
        self.assertEqual(create_unchoke_msg(), {"type": MessageType.UNCHOKE.value})
        self.assertEqual(create_interested_msg(), {"type": MessageType.INTERESTED.value})
        self.assertEqual(
            create_not_interested_msg(),
            {"type": MessageType.NOT_INTERESTED.value},
        )

    def test_nat_and_bad_peer_fields_share_announce(self):
        msg = create_announce_msg("a" * 64, "peer", 6881,
                                  udp_port=9000, public_ip="203.0.113.2",
                                  bad_peers=["dead"])
        self.assertEqual(msg["udp_port"], 9000)
        self.assertEqual(msg["bad_peers"], ["dead"])

    def test_receive_rejects_eof_invalid_json_and_oversize(self):
        for payload, error in [(b"", EOFError),
                               (struct.pack(">I", 0), ValueError),
                               (struct.pack(">I", 2 * 1024 * 1024 + 1), ValueError),
                               (struct.pack(">I", 2) + b"[]", ValueError),
                               (struct.pack(">I", 1) + b"{", ValueError)]:
            sock = Mock()
            chunks = [payload[:4], payload[4:]] if len(payload) > 4 else [payload]
            sock.recv.side_effect = chunks
            with self.assertRaises(error):
                recv_msg(sock)

    def test_send_raises_on_socket_failure_and_oversize(self):
        sock = Mock()
        sock.sendall.side_effect = OSError("closed")
        with self.assertRaises(OSError):
            send_msg(sock, {"type": "X"})
        with self.assertRaises(ValueError):
            send_msg(sock, {"data": "x" * (2 * 1024 * 1024)})


class TestBinaryPieceFraming(unittest.TestCase):
    def test_binary_piece_roundtrip_avoids_base64_overhead(self):
        payload_64k = bytes(range(256)) * 256
        msg = create_piece_msg(7, payload_64k)
        self.assertEqual(msg, {"type": MessageType.PIECE.value, "piece_index": 7, "data": payload_64k})

        # Kiểm tra định dạng byte trên dây.
        sender, receiver = socket.socketpair()
        try:
            sender.settimeout(2.0)
            receiver.settimeout(2.0)
            self.assertTrue(send_msg(sender, msg))
            sender.shutdown(socket.SHUT_WR)

            raw_wire = bytearray()
            while True:
                chunk = receiver.recv(65536)
                if not chunk:
                    break
                raw_wire.extend(chunk)
        finally:
            sender.close()
            receiver.close()

        expected_wire_len = 4 + 5 + len(payload_64k)
        self.assertEqual(len(raw_wire), expected_wire_len)
        self.assertEqual(struct.unpack_from(">I", raw_wire, 0)[0], 5 + len(payload_64k))
        self.assertEqual(raw_wire[4], BINARY_PIECE_TAG)
        self.assertEqual(struct.unpack_from(">I", raw_wire, 5)[0], 7)
        self.assertEqual(bytes(raw_wire[9:]), payload_64k)

        # Kiểm tra giải mã roundtrip qua recv_msg.
        sender, receiver = socket.socketpair()
        try:
            sender.settimeout(2.0)
            receiver.settimeout(2.0)
            self.assertTrue(send_msg(sender, msg))
            received = recv_msg(receiver)
        finally:
            sender.close()
            receiver.close()

        self.assertEqual(received, {"type": MessageType.PIECE.value, "piece_index": 7, "data": payload_64k})
        self.assertIsInstance(received["data"], bytes)

    def test_recv_msg_still_accepts_legacy_base64_piece_json(self):
        raw_bytes = b"legacy-piece-payload"
        encoded = base64.b64encode(raw_bytes).decode("utf-8")
        legacy_msg = {"type": MessageType.PIECE.value, "piece_index": 2, "data": encoded}

        sender, receiver = socket.socketpair()
        try:
            sender.settimeout(2.0)
            receiver.settimeout(2.0)
            self.assertTrue(send_msg(sender, legacy_msg))
            received = recv_msg(receiver)
        finally:
            sender.close()
            receiver.close()

        self.assertEqual(received, legacy_msg)
        self.assertIsInstance(received["data"], str)

    def test_binary_piece_rejects_truncated_and_oversize(self):
        truncated = struct.pack(">I", 4) + bytes([BINARY_PIECE_TAG, 0, 0, 0])
        sock = Mock()
        sock.recv.side_effect = [truncated[:4], truncated[4:]]
        with self.assertRaises(ValueError):
            recv_msg(sock)

        oversize_msg = create_piece_msg(0, b"x" * MAX_MESSAGE_BYTES)
        with self.assertRaises(ValueError):
            send_msg(Mock(), oversize_msg)

        for bad_index in (True, -1, 0x1_0000_0000):
            with self.assertRaises(ValueError):
                send_msg(Mock(), create_piece_msg(bad_index, b"ok"))

    def test_extract_piece_bytes_handles_binary_and_base64(self):
        raw = b"\x00\x01hello\xff"
        b64 = base64.b64encode(raw).decode("ascii")

        self.assertEqual(TransferEngine._extract_piece_bytes({"data": raw}), raw)
        self.assertEqual(TransferEngine._extract_piece_bytes({"data": bytearray(raw)}), raw)
        self.assertEqual(TransferEngine._extract_piece_bytes({"data": b64}), raw)
        self.assertIsNone(TransferEngine._extract_piece_bytes({"data": "!!!not-base64!!!"}))
        self.assertIsNone(TransferEngine._extract_piece_bytes({"data": 12345}))
        self.assertIsNone(TransferEngine._extract_piece_bytes({}))

    def test_enable_tcp_nodelay_sets_option_and_ignores_unsupported_socket(self):
        sock = Mock()
        enable_tcp_nodelay(sock)
        sock.setsockopt.assert_called_once_with(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        # Socket giả lập không có setsockopt hoặc socket AF_UNIX không ném ngoại lệ.
        enable_tcp_nodelay(object())
        s1, s2 = socket.socketpair()
        try:
            enable_tcp_nodelay(s1)
        finally:
            s1.close()
            s2.close()


if __name__ == "__main__":
    unittest.main()
