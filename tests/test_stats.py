import unittest

from peer.stats import RateMeter


class RateMeterTest(unittest.TestCase):
    def test_slow_large_piece_does_not_look_like_a_stall(self):
        # Mạng ~128 KB/s cần 8 giây cho một mảnh 1 MiB: giữa hai mảnh tốc độ không được về 0.
        meter = RateMeter()
        meter.add(1_048_576, now=100.0)
        self.assertGreater(meter.rate(now=108.0), 0)

    def test_rate_returns_to_zero_when_transfer_stops(self):
        meter = RateMeter()
        meter.add(1_048_576, now=100.0)
        self.assertEqual(meter.rate(now=111.0), 0.0)


if __name__ == "__main__":
    unittest.main()
