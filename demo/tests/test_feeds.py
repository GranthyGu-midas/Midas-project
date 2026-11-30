"""Protocol, durability and chart tests that do not launch native processes."""

import importlib.util
import io
from pathlib import Path
import struct
import sys
import tempfile
import unittest

DEMO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DEMO))
from feeds import (Bundle, FRAME_END, FRAME_HEADER, FRAME_MAGIC, FRAME_TRAILER,
                   JournalReader, MarketView, TRADE, crc32c, read_frame)

spec = importlib.util.spec_from_file_location("chronoflow_fixture", DEMO.parent / "tests/chronoflow/process.py")
fixture_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture_module)


def frame(kind, sequence, input_sequence, source_time, dataset, payload=b"", count=0):
    header = FRAME_HEADER.pack(FRAME_MAGIC, kind, len(payload), sequence, 1, 1,
                               count if kind == 1 else 0, count, 1, input_sequence, source_time, dataset)
    return header + payload + FRAME_TRAILER.pack(crc32c(header + payload), FRAME_END)


class FeedTests(unittest.TestCase):
    def test_crc32c_known_vector(self):
        self.assertEqual(crc32c(b"123456789"), 0xE3069283)

    def test_visible_uncommitted_frame_is_not_consumed(self):
        data = frame(2, 10, 17, 123, bytes(32))
        source = io.BytesIO(data)
        self.assertIsNone(read_frame(source, boundary=9))
        self.assertEqual(source.tell(), 0)
        self.assertEqual(read_frame(source, boundary=10)["input"], 17)

    def test_partial_frame_and_trade_byte_boundary_are_retryable(self):
        data = frame(1, 4, 8, 123, bytes(32))
        source = io.BytesIO(data[:-1])
        self.assertIsNone(read_frame(source, boundary=4))
        self.assertEqual(source.tell(), 0)
        source = io.BytesIO(data)
        self.assertIsNone(read_frame(source, boundary=4, limit=len(data) - 1))
        self.assertEqual(source.tell(), 0)
        self.assertIsNotNone(read_frame(source, boundary=4, limit=len(data)))

    def test_corrupt_frame_is_rejected(self):
        data = bytearray(frame(2, 1, 1, 123, bytes(32)))
        data[55] ^= 1
        with self.assertRaisesRegex(ValueError, "CRC32C"):
            read_frame(io.BytesIO(data), boundary=1)

    def test_per_shard_global_sequence_counts_and_promotion_dedup(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture_module.fixture(root / "bundle")
            bundle = Bundle(root / "bundle")
            try:
                self.assertEqual(bundle.progress(1, 8), (2, 2))
                self.assertEqual(bundle.progress(2, 8), (2, 2))
                record = bundle.record(5)
                trade = TRADE.pack(1, 888, b"BTC", 10100000000, 100000000,
                                   record[3], (1 << 48) | (1 << 47) | 2, b"q_btc_buy", b"q_btc_sell")
                data = frame(1, 5, 5, record[1], bundle.dataset, trade, 1)
                for name in ("A", "B"):
                    folder = root / name / "shard-1/trades"
                    folder.mkdir(parents=True)
                    (folder / "trades.log").write_bytes(data)
                    checkpoint = root / name / "shard-1/checkpoints"
                    checkpoint.mkdir()
                    (checkpoint / "book-5.bin").write_bytes(
                        frame(3, 5, 5, record[1], bundle.dataset, struct.pack("<QHQQ", 1, 1, len(data), 1)))
                reader = JournalReader(bundle, 1)
                status = {"seq": 5, "trade_end": len(data)}
                result = reader.poll(root / "A", status)
                self.assertEqual(len(result), 1)
                self.assertEqual(result[0]["side"], "buy")
                self.assertEqual(result[0]["time"], record[1] // 1000000)
                self.assertEqual(reader.input, 5)
                self.assertEqual(reader.poll(root / "B", status), [])
                self.assertEqual(reader.input, 5)
            finally:
                bundle.close()

    def test_strategy_fill_cannot_inherit_the_previous_q_order_aggressor(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture_module.fixture(root / "bundle")
            bundle = Bundle(root / "bundle")
            try:
                record = bundle.record(5)
                trade = TRADE.pack(1, 1234567890, b"BTC", 10100000000, 100000000,
                                   record[3], 42, b"q_btc_buy", b"alice")
                data = frame(1, 6, 5, record[1], bundle.dataset, trade, 1)
                path = root / "engine/shard-1/trades"
                path.mkdir(parents=True)
                (path / "trades.log").write_bytes(data)
                result = JournalReader(bundle, 1).poll(root / "engine", {"seq": 6, "trade_end": len(data)})
                self.assertEqual(result[0]["side"], "unknown")
                self.assertFalse(result[0]["background_only"])
                self.assertEqual(result[0]["time"], record[1] // 1000000)
                self.assertEqual(result[0]["wall_time"], 1234)
            finally:
                bundle.close()

    def test_ohlcv_uses_source_time_and_leaves_empty_intervals_empty(self):
        view = MarketView()
        view.add([{"id": "1", "time": 1100, "price": 100, "quantity": 2},
                  {"id": "2", "time": 1200, "price": 98, "quantity": 3},
                  {"id": "3", "time": 1500, "price": 102, "quantity": 1},
                  {"id": "4", "time": 3500, "price": 101, "quantity": 4}])
        result = view.export()
        self.assertEqual(result["candles"], [[1000, 100, 102, 98, 102, 6], [3000, 101, 101, 101, 101, 4]])
        self.assertEqual(result["trade_count"], 4)
        self.assertEqual(result["volume"], 10)
        self.assertEqual(result["trades"][0]["id"], "4")


if __name__ == "__main__":
    unittest.main()
