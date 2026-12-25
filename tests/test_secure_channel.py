"""Kiểm thử đơn vị cho kênh mã hóa (protocol/secure.py)."""

import os
import socket
import threading
import unittest

from protocol.messages import create_bitfield_msg, create_piece_msg, recv_msg, send_msg
from protocol.secure import SecureChannel, new_keypair

INFO_HASH = "ab" * 32


def make_pair(info_hash_b=INFO_HASH):
    """Giả lập HANDSHAKE: hai bên đổi public key rồi bọc hai đầu socket."""
    a, b = socket.socketpair()
    priv_a, pub_a = new_keypair()
    priv_b, pub_b = new_keypair()
    ch_a = SecureChannel(a, priv_a, pub_b, INFO_HASH, is_initiator=True)
    ch_b = SecureChannel(b, priv_b, pub_a, info_hash_b, is_initiator=False)
    return a, b, ch_a, ch_b


class SecureChannelTest(unittest.TestCase):
    def test_roundtrip_piece_both_directions(self):
        a, b, ch_a, ch_b = make_pair()
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        piece = os.urandom(512 * 1024)
        received = []
        reader = threading.Thread(target=lambda: received.append(recv_msg(ch_b)))
        reader.start()
        send_msg(ch_a, create_piece_msg(3, piece))
        reader.join(timeout=10)
        self.assertEqual(received[0]["piece_index"], 3)
        send_msg(ch_b, {"type": "HAVE", "piece_index": 3})
        self.assertEqual(recv_msg(ch_a)["type"], "HAVE")

    def test_bitfield_is_one_bit_per_piece_inside_encrypted_channel(self):
        a, b, ch_a, ch_b = make_pair()
        relay_in, relay_out = socket.socketpair()
        for s in (a, b, relay_in, relay_out):
            self.addCleanup(s.close)
        owned = [i % 3 == 0 for i in range(10_240)]
        send_msg(ch_a, create_bitfield_msg(owned))
        # 4 độ dài + 1 thẻ + 4 số mảnh + 1280 byte bit + 16 thẻ xác thực (JSON cần hơn 60 KB).
        b.settimeout(2.0)
        frame = b.recv(65536)
        self.assertEqual(len(frame), 1_305)
        relay_in.sendall(frame)
        ch_b.sock = relay_out
        self.assertEqual(recv_msg(ch_b), {"type": "BITFIELD", "bitfield": owned})

    def test_eavesdropper_sees_no_plaintext(self):
        a, b, ch_a, _ = make_pair()
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        send_msg(ch_a, {"type": "PIECE", "data": "BI_MAT_CUA_NHOM"})
        raw = b.recv(65536)  # đọc thẳng socket như kẻ nghe lén
        self.assertNotIn(b"BI_MAT_CUA_NHOM", raw)
        self.assertNotIn(b"PIECE", raw)

    def test_tampered_frame_is_rejected(self):
        a, b, ch_a, ch_b = make_pair()
        relay_in, relay_out = socket.socketpair()
        for s in (a, b, relay_in, relay_out):
            self.addCleanup(s.close)
        send_msg(ch_a, {"type": "HAVE", "piece_index": 1})
        frame = bytearray(b.recv(65536))
        frame[10] ^= 0x01  # relay sửa 1 bit
        relay_in.sendall(bytes(frame))
        ch_b.sock = relay_out
        with self.assertRaises(ValueError):
            recv_msg(ch_b)

    def test_replayed_frame_is_rejected(self):
        a, b, ch_a, ch_b = make_pair()
        relay_in, relay_out = socket.socketpair()
        for s in (a, b, relay_in, relay_out):
            self.addCleanup(s.close)
        send_msg(ch_a, {"type": "HAVE", "piece_index": 1})
        frame = b.recv(65536)
        relay_in.sendall(frame + frame)  # phát lại cùng một gói
        ch_b.sock = relay_out
        recv_msg(ch_b)
        with self.assertRaises(ValueError):
            recv_msg(ch_b)

    def test_different_info_hash_cannot_talk(self):
        a, b, ch_a, ch_b = make_pair(info_hash_b="cd" * 32)
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        send_msg(ch_a, {"type": "HAVE", "piece_index": 1})
        with self.assertRaises(ValueError):
            recv_msg(ch_b)

    def test_invalid_pubkey_is_rejected(self):
        a, b = socket.socketpair()
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        priv, _ = new_keypair()
        for bad in (None, "", "khong-phai-base64!!", "QUJD"):  # "QUJD" = 3 byte
            with self.assertRaises(ValueError):
                SecureChannel(a, priv, bad, INFO_HASH, is_initiator=True)

    def test_concurrent_senders_keep_nonce_order(self):
        a, b, ch_a, ch_b = make_pair()
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        received = []
        reader = threading.Thread(target=lambda: received.extend(recv_msg(ch_b) for _ in range(200)))
        reader.start()
        senders = [threading.Thread(target=lambda i=i: [send_msg(ch_a, {"type": "HAVE", "piece_index": i})
                                                        for _ in range(50)]) for i in range(4)]
        for t in senders:
            t.start()
        for t in senders:
            t.join()
        reader.join(timeout=10)
        self.assertEqual(len(received), 200)


if __name__ == "__main__":
    unittest.main()
