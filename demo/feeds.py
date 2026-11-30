"""Read-only market observations. No orders or replay acknowledgements originate here."""

from array import array
from bisect import bisect_right
from collections import deque
import json
import mmap
from pathlib import Path
import socket
import struct
import time


RECORD = struct.Struct("<QQQQqqHHHBBBB6x")
FILE_HEADER = struct.Struct("<8sHHIQQ32s")
FRAME_HEADER = struct.Struct("<QIIQQQIIQQQ32s")
FRAME_TRAILER = struct.Struct("<IQ")
TRADE = struct.Struct("<QQ32sqqQQ32s32s")
MARKET_HEADER = struct.Struct("<BB16sHQQ")
LEVEL = struct.Struct("<BqQQ")
FRAME_MAGIC = 0x34474F4C424C4D
FRAME_END = 0x34444E45424C4D


def crc_table():
    table = []
    for value in range(256):
        for _ in range(8):
            value = (value >> 1) ^ (0x82F63B78 if value & 1 else 0)
        table.append(value)
    return table


CRC_TABLE = crc_table()


def crc32c(data):
    value = 0xFFFFFFFF
    for byte in data:
        value = CRC_TABLE[(value ^ byte) & 255] ^ (value >> 8)
    return value ^ 0xFFFFFFFF


class Bundle:
    """Memory-map the normalized input; index each shard's global sequence numbers."""

    def __init__(self, path):
        self.path = Path(path).resolve()
        self.manifest = json.loads((self.path / "manifest.json").read_text())
        self.actors = {actor["name"] for actor in self.manifest.get("actors", [])}
        self.dataset = bytes.fromhex(self.manifest["dataset_id"])
        self.start = int(self.manifest["start_ns"])
        self.duration = int(self.manifest["duration_ns"])
        self.counts = []
        self.maps = []
        self.sequences = {1: array("Q"), 2: array("Q")}
        self.bootstrap_counts = {1: 0, 2: 0}
        try:
            sequence = 0
            for name in ("bootstrap.bin", "events.bin"):
                with (self.path / name).open("rb") as source:
                    data = mmap.mmap(source.fileno(), 0, access=mmap.ACCESS_READ)
                self.maps.append(data)
                magic, version, header, width, count, start, dataset = FILE_HEADER.unpack_from(data)
                if (magic, version, header, width, start, dataset) != (
                    b"MIDASQ01", 1, 64, 64, self.start, self.dataset
                ) or len(data) != 64 + 64 * count:
                    raise ValueError(f"Invalid normalized bundle: {name}")
                self.counts.append(count)
                for position in range(64, len(data), 64):
                    row = RECORD.unpack_from(data, position)
                    sequence += 1
                    if row[0] != sequence or row[6] not in self.sequences:
                        raise ValueError("Demo requires contiguous inputs on BTC/ETH shards 1/2")
                    self.sequences[row[6]].append(sequence)
                    if name == "bootstrap.bin":
                        self.bootstrap_counts[row[6]] += 1
        except Exception:
            self.close()
            raise

    def record(self, sequence):
        if not 1 <= sequence <= sum(self.counts):
            return None
        index = 0 if sequence <= self.counts[0] else 1
        offset = sequence - 1 - (self.counts[0] if index else 0)
        return RECORD.unpack_from(self.maps[index], 64 + offset * 64)

    def progress(self, shard, sequence):
        count = bisect_right(self.sequences[shard], sequence)
        bootstrap = min(count, self.bootstrap_counts[shard])
        return bootstrap, count - bootstrap

    def info(self):
        return {
            "dataset": self.dataset.hex(),
            "name": self.path.name,
            "venue": self.manifest.get("source_venue", "normalized"),
            "start_ms": self.start // 1_000_000,
            "duration_ms": self.duration // 1_000_000,
            "bootstrap": self.counts[0],
            "events": self.counts[1],
        }

    def close(self):
        for data in self.maps:
            data.close()


def read_frame(source, boundary, limit=None):
    """Return a complete CRC-checked frame only inside the fsynced RPC boundary."""
    position = source.tell()
    if limit is not None and position + 116 > limit:
        return None
    header = source.read(FRAME_HEADER.size)
    if len(header) < FRAME_HEADER.size:
        source.seek(position)
        return None
    fields = FRAME_HEADER.unpack(header)
    magic, kind, size, sequence = fields[:4]
    if magic != FRAME_MAGIC or kind not in range(1, 6) or size > 64 * 1024 * 1024:
        raise ValueError("Unsupported or damaged v4 journal header")
    if sequence > boundary or (limit is not None and position + 116 + size > limit):
        source.seek(position)
        return None
    payload = source.read(size)
    trailer = source.read(FRAME_TRAILER.size)
    if len(payload) != size or len(trailer) != FRAME_TRAILER.size:
        source.seek(position)
        return None
    checksum, footer = FRAME_TRAILER.unpack(trailer)
    if footer != FRAME_END or crc32c(header + payload) != checksum:
        raise ValueError("Journal CRC32C/footer mismatch")
    return {
        "kind": kind,
        "seq": sequence,
        "count": fields[7],
        "input": fields[9],
        "time": fields[10],
        "dataset": fields[11],
        "payload": payload,
    }


class JournalReader:
    """Follow an active shard, including checkpoints, pruning and A/B root changes."""

    def __init__(self, bundle, shard):
        self.bundle = bundle
        self.shard = shard
        self.root = None
        self.offsets = {}
        self.trade_offset = 0
        self.sequence = 0
        self.input = 0
        self.source_time = 0
        self.last_trade = 0

    def update_progress(self, frame):
        if frame["dataset"] not in (bytes(32), self.bundle.dataset):
            raise ValueError("Journal belongs to a different replay dataset")
        if frame["seq"] >= self.sequence:
            self.sequence = frame["seq"]
            self.input = frame["input"]
            self.source_time = frame["time"]

    def poll(self, root, status):
        root = Path(root) / f"shard-{self.shard}"
        if root != self.root:
            self.root = root
            self.offsets.clear()
            self.trade_offset = 0
            self.sequence = 0
            # Keep last_trade across A/B promotion: copied history is not new trading.
        boundary = status["seq"]
        deadline = time.monotonic() + 0.06
        checkpoints = list((root / "checkpoints").glob("book-*.bin"))
        candidates = [path for path in checkpoints
                      if self.sequence < int(path.stem.split("-")[1]) <= boundary]
        if candidates:
            latest = max(candidates, key=lambda path: int(path.stem.split("-")[1]))
            try:
                with latest.open("rb") as source:
                    frame = read_frame(source, boundary)
                    if frame is not None and frame["kind"] == 3:
                        self.update_progress(frame)
            except FileNotFoundError:
                pass  # Atomic checkpoint publication may retire an older generation.

        segments = sorted((root / "orders").glob("delta-*.log"),
                          key=lambda path: int(path.stem.split("-")[1]))
        for index, path in enumerate(segments):
            if index + 1 < len(segments):
                next_generation = int(segments[index + 1].stem.split("-")[1])
                if next_generation <= self.sequence:
                    continue
            try:
                with path.open("rb") as source:
                    source.seek(self.offsets.get(path.name, 0))
                    while time.monotonic() < deadline:
                        frame = read_frame(source, boundary)
                        if frame is None:
                            break
                        self.update_progress(frame)
                        self.offsets[path.name] = source.tell()
            except FileNotFoundError:
                continue
            if time.monotonic() >= deadline:
                break

        trades = []
        path = root / "trades" / "trades.log"
        if path.exists():
            with path.open("rb") as source:
                source.seek(self.trade_offset)
                # Trade history has its own byte boundary, separate from order progress.
                deadline = time.monotonic() + 0.04
                while time.monotonic() < deadline:
                    frame = read_frame(source, boundary, status["trade_end"])
                    if frame is None:
                        break
                    if frame["kind"] != 1 or len(frame["payload"]) != frame["count"] * TRADE.size:
                        raise ValueError("Invalid trade journal payload")
                    if frame["dataset"] not in (bytes(32), self.bundle.dataset):
                        raise ValueError("Trade journal dataset mismatch")
                    record = self.bundle.record(frame["input"])
                    for row in TRADE.iter_unpack(frame["payload"]):
                        trade_id, wall_ns, symbol, price, quantity, buy, sell, buyer, seller = row
                        if trade_id <= self.last_trade:
                            continue
                        side = "unknown"
                        background = all(name.split(b"\0", 1)[0].decode() in self.bundle.actors
                                         for name in (buyer, seller))
                        # Strategy trades inherit the last Q watermark. Matching a resting Q
                        # order ID does not establish which participant was the aggressor.
                        if background and record and record[9] == 1:
                            if record[3] == buy and record[10] == 1:
                                side = "buy"
                            elif record[3] == sell and record[10] == 2:
                                side = "sell"
                        trades.append({
                            "id": str(trade_id),
                            "time": frame["time"] // 1_000_000,
                            "wall_time": wall_ns // 1_000_000,
                            "symbol": symbol.split(b"\0", 1)[0].decode(),
                            "price": price / 100_000_000,
                            "quantity": quantity / 100_000_000,
                            "side": side,
                            "background_only": background,
                        })
                        self.last_trade = trade_id
                    self.trade_offset = source.tell()
        return trades


def receive_exact(connection, length):
    result = bytearray()
    while len(result) < length:
        block = connection.recv(length - len(result))
        if not block:
            raise ConnectionError("Publisher closed the snapshot query")
        result.extend(block)
    return bytes(result)


def snapshot(port, symbol):
    with socket.create_connection(("127.0.0.1", port), timeout=0.35) as connection:
        connection.sendall(struct.pack("<H", symbol))
        size, = struct.unpack("<H", receive_exact(connection, 2))
        if not MARKET_HEADER.size <= size <= MARKET_HEADER.size + 10 * LEVEL.size:
            raise ValueError("Invalid publisher snapshot length")
        packet = receive_exact(connection, size)
    version, kind, epoch, identifier, sequence, timestamp = MARKET_HEADER.unpack_from(packet)
    if (version, kind, identifier) != (3, 2, symbol):
        raise ValueError("Publisher snapshot protocol mismatch")
    result = {"bids": [], "asks": [], "timestamp_ms": timestamp // 1_000_000,
              "sequence": str(sequence), "epoch": epoch.hex()}
    for side, price, quantity, orders in LEVEL.iter_unpack(packet[MARKET_HEADER.size:]):
        if side not in (1, 2):
            raise ValueError("Invalid book side")
        result["bids" if side == 1 else "asks"].append({
            "price": price / 100_000_000,
            "quantity": quantity / 100_000_000,
            "orders": orders,
        })
    result["bids"].sort(key=lambda row: row["price"], reverse=True)
    result["asks"].sort(key=lambda row: row["price"])
    return result


class MarketView:
    """One-second OHLCV from committed simulated fills, never reference trades."""

    def __init__(self):
        self.candles = {}
        self.tape = deque(maxlen=24)
        self.trade_count = 0
        self.volume = 0.0
        self.first = None
        self.last = None

    def add(self, trades):
        for trade in trades:
            price = trade["price"]
            quantity = trade["quantity"]
            bucket = trade["time"] // 1000 * 1000
            candle = self.candles.get(bucket)
            if candle is None:
                self.candles[bucket] = [bucket, price, price, price, price, quantity]
            else:
                candle[2] = max(candle[2], price)
                candle[3] = min(candle[3], price)
                candle[4] = price
                candle[5] += quantity
            if self.first is None:
                self.first = price
            self.last = price
            self.volume += quantity
            self.trade_count += 1
            self.tape.appendleft(trade)

    def export(self):
        return {
            "candles": [list(value) for _, value in sorted(self.candles.items())],
            "trades": list(self.tape),
            "trade_count": self.trade_count,
            "volume": self.volume,
            "last": self.last,
            "change": (self.last / self.first - 1) * 100 if self.first else None,
        }
