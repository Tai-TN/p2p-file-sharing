"""Kiểm thử đơn vị cho khóa phiên UDP (protocol/secure.py, lớp UdpSession)."""

import struct
import unittest

from nat.udp_transfer import ACK, DATA, HEADER, MAGIC, NAK, REQUEST
from protocol.secure import UdpSession, new_keypair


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

    def test_nonce_differs_by_packet_kind(self):
        """REQUEST và ACK cùng chiều, cùng số gói 0 không được trùng nonce (mục 5.4)."""
        nonces = {UdpSession._nonce(header(kind)) for kind in (REQUEST, DATA, ACK, NAK)}
        self.assertEqual(len(nonces), 4)
        self.assertNotEqual(UdpSession._nonce(header(DATA, seq=1)),
                            UdpSession._nonce(header(DATA, seq=2)))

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

    def test_sequence_number_limit(self):
        a, _ = make_pair()
        with self.assertRaises(ValueError):
            a.seal(header(DATA, seq=1 << 24), b"x")
        a.seal(header(DATA, seq=(1 << 24) - 1), b"x")

    def test_retransmission_gives_identical_ciphertext(self):
        a, _ = make_pair()
        h = header(DATA, seq=7)
        self.assertEqual(a.seal(h, b"cung doan"), a.seal(h, b"cung doan"))

    def test_packet_size(self):
        a, _ = make_pair()
        h = header(DATA)
        self.assertEqual(len(h) + len(a.seal(h, bytes(1024))), 21 + 1024 + 16)
        self.assertEqual(struct.calcsize("!4sB8sII"), 21)


if __name__ == "__main__":
    unittest.main()
