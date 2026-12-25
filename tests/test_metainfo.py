import os
import tempfile
import unittest

from storage.metainfo import choose_piece_length, create_metainfo

KIB = 1024
MIB = 1024 * KIB
GIB = 1024 * MIB


class ChoosePieceLengthTest(unittest.TestCase):
    def test_piece_length_grows_with_file_size(self):
        cases = [
            (0, 262_144),
            (1, 262_144),
            (256 * MIB, 262_144),
            (256 * MIB + 1, 524_288),
            (1 * GIB, 524_288),
            (1 * GIB + 1, 1_048_576),
            (100 * GIB, 1_048_576),
        ]
        for file_size, expected in cases:
            with self.subTest(file_size=file_size):
                self.assertEqual(choose_piece_length(file_size), expected)


class CreateMetainfoTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.source = os.path.join(tmp.name, "data.bin")
        with open(self.source, "wb") as f:
            f.write(b"x" * (512 * KIB + 1))

    def test_piece_length_is_chosen_automatically(self):
        info = create_metainfo(self.source)["info"]
        self.assertEqual(info["piece_length"], 262_144)
        self.assertEqual(len(info["pieces"]), 3)

    def test_folder_piece_length_follows_total_size(self):
        # Mỗi tệp 150 MiB chỉ cần mảnh 256 KiB, nhưng cả thư mục 300 MiB thì cần 512 KiB.
        folder = os.path.join(os.path.dirname(self.source), "folder")
        os.mkdir(folder)
        for name in ("a.bin", "b.bin"):
            with open(os.path.join(folder, name), "wb") as f:
                f.truncate(150 * MIB)
        info = create_metainfo(folder)["info"]
        self.assertEqual(info["piece_length"], 524_288)
        self.assertEqual(len(info["pieces"]), 600)

    def test_explicit_piece_length_is_kept(self):
        info = create_metainfo(self.source, piece_length=100_000)["info"]
        self.assertEqual(info["piece_length"], 100_000)
        self.assertEqual(len(info["pieces"]), 6)

    def test_file_with_too_many_pieces_is_rejected(self):
        with open(self.source, "wb") as f:
            f.truncate(1_048_577)
        with self.assertRaisesRegex(ValueError, "quá lớn"):
            create_metainfo(self.source, piece_length=1)


if __name__ == "__main__":
    unittest.main()
