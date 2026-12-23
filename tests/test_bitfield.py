import json
import socket
import struct
import threading
import unittest
from unittest.mock import Mock

from protocol.messages import create_bitfield_msg, recv_msg, send_msg


def wire_bytes(message) -> bytes:
    """Trả về đúng dãy byte mà send_msg đưa lên socket."""
    sock = Mock()
    send_msg(sock, message)
    return b"".join(call.args[0] for call in sock.sendall.call_args_list)


def receive(raw: bytes):
    """Đưa dãy byte thô qua socket thật rồi đọc bằng recv_msg."""
    sender, receiver = socket.socketpair()
    with sender, receiver:
        receiver.settimeout(2.0)
        # Gửi ở luồng riêng: frame lớn hơn bộ đệm socket sẽ chờ bên nhận đọc.
        threading.Thread(target=sender.sendall, args=(raw,), daemon=True).start()
        return recv_msg(receiver)


class BitfieldFrameTest(unittest.TestCase):
    def test_sent_as_one_bit_per_piece(self):
        # Có mảnh 0, 2, 9 trong 10 mảnh: 10100000 01000000.
        owned = [i in (0, 2, 9) for i in range(10)]
        self.assertEqual(wire_bytes(create_bitfield_msg(owned)),
                         bytes.fromhex("00000007 02 0000000a a040"))

    def test_large_file_bitfield_size(self):
        self.assertEqual(len(wire_bytes(create_bitfield_msg([True] * 10_240))), 1_289)

    def test_receiver_gets_back_the_same_pieces(self):
        for count in (0, 1, 7, 8, 9, 10_240):
            owned = [i % 3 == 0 for i in range(count)]
            with self.subTest(count=count):
                message = receive(wire_bytes(create_bitfield_msg(owned)))
                self.assertEqual(message, {"type": "BITFIELD", "bitfield": owned})

    def test_json_bitfield_from_old_version_is_still_read(self):
        body = json.dumps({"type": "BITFIELD", "bitfield": [True, False]}).encode()
        message = receive(struct.pack(">I", len(body)) + body)
        self.assertEqual(message["bitfield"], [True, False])

    def test_malformed_frames_are_rejected(self):
        frames = {
            "thiếu số mảnh": "00000004 02 000000",
            "thiếu byte bit": "00000006 02 0000000a a0",
            "thừa byte bit": "00000008 02 0000000a a04000",
            "bit thừa khác 0": "00000007 02 0000000a a041",
        }
        for name, raw in frames.items():
            with self.subTest(name), self.assertRaises(ValueError):
                receive(bytes.fromhex(raw))

    def test_piece_count_is_limited(self):
        # 1.048.576 mảnh là mức tối đa; nhiều hơn 1 mảnh thì cả hai phía đều từ chối.
        self.assertEqual(len(receive(wire_bytes(create_bitfield_msg([True] * 1_048_576)))["bitfield"]),
                         1_048_576)
        with self.assertRaises(ValueError):
            receive(struct.pack(">IBI", 5 + 131_073, 2, 1_048_577) + bytes(131_073))
        with self.assertRaises(ValueError):
            send_msg(Mock(), create_bitfield_msg([True] * 1_048_577))


if __name__ == "__main__":
    unittest.main()
