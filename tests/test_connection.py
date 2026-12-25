import unittest
from unittest.mock import patch

from peer.connection import PeerConnection
from protocol.messages import MessageType
from protocol.secure import SecureChannel, new_keypair


class FakeSocket:
    """Socket giả lập để kiểm tra PeerConnection mà không cần mở cổng TCP."""

    def __init__(self, received_messages):
        self.received_messages = list(received_messages)
        self.sent_messages = []
        self.timeout = None
        self.closed = False

    def settimeout(self, timeout):
        self.timeout = timeout

    def connect(self, address):
        self.address = address

    def close(self):
        self.closed = True


class TestPeerConnection(unittest.TestCase):
    @patch("peer.connection.recv_msg")
    @patch("peer.connection.send_msg", return_value=True)
    @patch("peer.connection.socket.socket")
    def test_connect_performs_handshake_and_reads_bitfield(
        self, socket_factory, send_message, receive_message
    ):
        fake_socket = FakeSocket(
            [
                {
                    "type": MessageType.HANDSHAKE_RESPONSE.value,
                    "info_hash": "ab" * 32,
                    # Máy kia phải trả khóa công khai thì mới lập được kênh mã hóa.
                    "pubkey": new_keypair()[1],
                },
                {
                    "type": MessageType.BITFIELD.value,
                    "bitfield": [True, False],
                },
            ]
        )
        socket_factory.return_value = fake_socket
        receive_message.side_effect = fake_socket.received_messages

        connection = PeerConnection("local", "remote", "ab" * 32, "127.0.0.1", 7001)

        self.assertTrue(connection.connect())
        self.assertEqual(connection.bitfield, [True, False])
        # Sau HANDSHAKE, socket được bọc trong kênh mã hóa.
        self.assertIsInstance(connection.socket, SecureChannel)
        self.assertIs(connection.socket.sock, fake_socket)
        self.assertEqual(send_message.call_count, 1)
        self.assertIn("pubkey", send_message.call_args_list[0].args[1])

        connection.close()
        self.assertTrue(fake_socket.closed)

    @patch("peer.connection.recv_msg")
    def test_receive_updates_choke_state(self, receive_message):
        connection = PeerConnection("local", "remote", "hash", "127.0.0.1", 7001)
        connection.socket = FakeSocket([])

        receive_message.return_value = {"type": MessageType.UNCHOKE.value}
        connection.receive()
        self.assertFalse(connection.is_choked)

        receive_message.return_value = {"type": MessageType.CHOKE.value}
        connection.receive()
        self.assertTrue(connection.is_choked)

    def test_send_interested_is_sent_only_once(self):
        connection = PeerConnection("local", "remote", "hash", "127.0.0.1", 7001)
        connection.socket = FakeSocket([])

        with patch("peer.connection.send_msg", return_value=True) as send_message:
            self.assertTrue(connection.send_interested())
            self.assertTrue(connection.send_interested())

        self.assertEqual(send_message.call_count, 1)
        self.assertTrue(connection.is_interested)

    @patch("peer.connection.recv_msg")
    def test_request_piece_skips_control_messages(self, receive_message):
        connection = PeerConnection("local", "remote", "hash", "127.0.0.1", 7001)
        connection.socket = FakeSocket([])
        receive_message.side_effect = [
            {"type": MessageType.KEEP_ALIVE.value},
            {"type": MessageType.UNCHOKE.value},
            {"type": MessageType.PIECE.value, "piece_index": 3},
        ]

        with patch("peer.connection.send_msg", return_value=True):
            response = connection.request_piece(3)

        self.assertEqual(response["type"], MessageType.PIECE.value)
        self.assertFalse(connection.is_choked)

    @patch("peer.connection.recv_msg")
    def test_receive_updates_bitfield_on_have_message(self, receive_message):
        have_events = []
        def on_have_cb(peer_id, idx):
            have_events.append((peer_id, idx))

        connection = PeerConnection("local", "remote_01", "hash", "127.0.0.1", 7001, on_have=on_have_cb)
        connection.socket = FakeSocket([])
        connection.bitfield = [False, False, False]

        receive_message.return_value = {"type": MessageType.HAVE.value, "piece_index": 1}
        msg = connection.receive()

        self.assertEqual(msg.get("type"), MessageType.HAVE.value)
        self.assertTrue(connection.bitfield[1])
        self.assertEqual(have_events, [("remote_01", 1)])

    @patch("peer.connection.recv_msg")
    @patch("peer.connection.send_msg", return_value=True)
    def test_send_request_and_receive_piece_or_control_skips_non_response_frames(
        self, send_message, receive_message
    ):
        """Kiểm tra send_request gửi REQUEST(5) và receive_piece_or_control bỏ qua frame trung gian."""
        connection = PeerConnection("local", "remote", "hash", "127.0.0.1", 7001)
        fake_socket = FakeSocket([])
        connection.socket = fake_socket
        connection.bitfield = [False] * 6

        self.assertTrue(connection.send_request(5))
        send_message.assert_called_once_with(
            fake_socket,
            {"type": MessageType.REQUEST.value, "piece_index": 5},
        )

        # Trộn KEEP_ALIVE/HAVE/UNCHOKE trước PIECE, CHOKE và ERROR.
        receive_message.side_effect = [
            {"type": MessageType.KEEP_ALIVE.value},
            {"type": MessageType.HAVE.value, "piece_index": 2},
            {"type": MessageType.UNCHOKE.value},
            {"type": MessageType.PIECE.value, "piece_index": 5, "data": b"abc"},
            {"type": MessageType.KEEP_ALIVE.value},
            {"type": MessageType.CHOKE.value},
            {"type": MessageType.HAVE.value, "piece_index": 3},
            {"type": MessageType.ERROR.value, "piece_index": 4},
        ]

        piece_msg = connection.receive_piece_or_control()
        self.assertEqual(piece_msg["type"], MessageType.PIECE.value)
        self.assertEqual(piece_msg["piece_index"], 5)
        self.assertTrue(connection.bitfield[2])
        self.assertFalse(connection.is_choked)

        choke_msg = connection.receive_piece_or_control()
        self.assertEqual(choke_msg["type"], MessageType.CHOKE.value)
        self.assertTrue(connection.is_choked)

        error_msg = connection.receive_piece_or_control()
        self.assertEqual(error_msg["type"], MessageType.ERROR.value)
        self.assertEqual(error_msg["piece_index"], 4)
        self.assertTrue(connection.bitfield[3])


if __name__ == "__main__":
    unittest.main()
