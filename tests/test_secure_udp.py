"""Kiểm thử đơn vị cho khóa phiên UDP (protocol/secure.py, lớp UdpSession)."""

import struct
import unittest

from nat.udp_transfer import ACK, CHUNK_SIZE, DATA, HEADER, MAGIC, REQUEST, SACK
from protocol.secure import UDP_REPLAY_WINDOW, UdpSession, new_keypair


def header(kind, nonce=b"12345678", piece=0, seq=0):
    return HEADER.pack(MAGIC, kind, nonce, piece, seq)


def make_pair():
    key_a, pub_a = new_keypair()
    key_b, pub_b = new_keypair()
    return UdpSession(key_a, pub_b, "B"), UdpSession(key_b, pub_a, "A")


class UdpSessionTest(unittest.TestCase):
    def test_both_directions_roundtrip(self):
        a, b = make_pair()
        h = header(DATA, seq=5)
        self.assertEqual(b.open(h, a.seal(h, b"tu A sang B")), b"tu A sang B")
        self.assertEqual(a.open(h, b.seal(h, b"tu B sang A")), b"tu B sang A")
        empty = header(ACK, seq=5)
        self.assertEqual(b.open(empty, a.seal(empty, b"")), b"")  # ACK rỗng vẫn có thẻ 16 byte

    def test_directions_use_different_keys(self):
        a, b = make_pair()
        h = header(DATA)
        with self.assertRaises(ValueError):
            a.open(h, a.seal(h, b"gui cho chinh minh"))  # gói phản xạ lại không mở được

    def test_every_packet_gets_a_fresh_counter(self):
        """Hai gói cùng phần đầu (ví dụ SACK lặp với bitmask khác) không bao giờ trùng nonce."""
        a, b = make_pair()
        h = header(SACK, seq=7)
        first, second = a.seal(h, b"bitmask-1"), a.seal(h, b"bitmask-2")
        self.assertNotEqual(first[:8], second[:8])
        self.assertEqual(int.from_bytes(second[:8], "big"), int.from_bytes(first[:8], "big") + 1)
        self.assertEqual(b.open(h, first), b"bitmask-1")
        self.assertEqual(b.open(h, second), b"bitmask-2")

    def test_replayed_packet_is_rejected(self):
        a, b = make_pair()
        h = header(REQUEST)
        packet = a.seal(h, b"\xab" * 32)
        b.open(h, packet)
        with self.assertRaises(ValueError):
            b.open(h, packet)

    def test_out_of_order_inside_window_is_accepted_once(self):
        a, b = make_pair()
        h = header(DATA)
        packets = [a.seal(h, bytes([i])) for i in range(5)]
        for i in (4, 0, 2, 1, 3):                    # đến sai thứ tự
            self.assertEqual(b.open(h, packets[i]), bytes([i]))
        with self.assertRaises(ValueError):
            b.open(h, packets[2])                    # lặp lại sau khi đã nhận

    def test_packet_older_than_window_is_rejected(self):
        a, b = make_pair()
        h = header(DATA)
        old = a.seal(h, b"cu")
        for _ in range(UDP_REPLAY_WINDOW):
            a.seal(h, b"bo qua")                     # gói mất trên đường
        b.open(h, a.seal(h, b"moi"))
        with self.assertRaises(ValueError):
            b.open(h, old)

    def test_forged_packet_does_not_move_the_window(self):
        a, b = make_pair()
        h = header(DATA)
        genuine = a.seal(h, b"that")
        forged = (10 ** 6).to_bytes(8, "big") + genuine[8:]   # bộ đếm giả rất lớn
        with self.assertRaises(ValueError):
            b.open(h, forged)
        self.assertEqual(b.open(h, genuine), b"that")

    def test_tampered_header_or_body_is_rejected(self):
        a, b = make_pair()
        h = header(DATA, piece=3, seq=9)
        sealed = a.seal(h, b"noi dung manh")
        for index in range(len(h)):
            bad = bytearray(h)
            bad[index] ^= 0x01
            with self.assertRaises(ValueError):
                b.open(bytes(bad), sealed)
        bad_body = bytearray(sealed)
        bad_body[0] ^= 0x01
        with self.assertRaises(ValueError):
            b.open(h, bytes(bad_body))
        with self.assertRaises(ValueError):
            b.open(h, sealed[:10])  # thiếu thẻ xác thực

    def test_other_session_cannot_open(self):
        a, _ = make_pair()
        _, other = make_pair()
        h = header(REQUEST)
        with self.assertRaises(ValueError):
            other.open(h, a.seal(h, b"\xab" * 32))

    def test_invalid_or_reflected_pubkey_is_rejected(self):
        key, pub = new_keypair()
        for bad in (None, "", "QUJD", "khong-phai-base64!!"):
            with self.assertRaises(ValueError):
                UdpSession(key, bad)
        with self.assertRaises(ValueError):
            UdpSession(key, pub)  # khóa của chính mình

    def test_packet_size(self):
        a, _ = make_pair()
        h = header(DATA)
        self.assertEqual(len(h) + len(a.seal(h, bytes(CHUNK_SIZE))), 21 + 8 + CHUNK_SIZE + 16)
        self.assertLessEqual(21 + 8 + CHUNK_SIZE + 16 + 28, 1500)  # + phần đầu IP/UDP, dưới MTU
        self.assertEqual(struct.calcsize("!4sB8sII"), 21)


if __name__ == "__main__":
    unittest.main()
