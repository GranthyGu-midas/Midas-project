"""Incrementally present the StrategyRunner's persisted mark-to-market curve."""

import csv
import math


class PerformanceReader:
    def __init__(self, path):
        self.path = path
        self.offset = 0
        self.header = None
        self.points = []
        self.last = None
        self.last_valid = None
        self.peak = None
        self.drawdown = 0
        self.samples = 0
        self.error = None

    def poll(self):
        if not self.path.exists():
            return
        try:
            with self.path.open("rb") as source:
                source.seek(self.offset)
                for _ in range(2000):
                    raw = source.readline()
                    if not raw.endswith(b"\n"):
                        break
                    fields = next(csv.reader([raw.decode()]))
                    if self.header is None:
                        self.header = fields
                    else:
                        if len(fields) != len(self.header):
                            raise ValueError("Incomplete performance CSV row")
                        row = dict(zip(self.header, fields))
                        point = {key: float(row[key]) for key in
                                 ("initial_equity", "equity", "net_pnl", "hold_pnl", "fees")}
                        if not all(math.isfinite(value) for value in point.values()):
                            raise ValueError("Non-finite performance value")
                        point.update(timestamp_ms=int(row["timestamp_ms"]), source_ms=int(row["source_ms"]),
                                     valid=row["valid"] == "1", trades=int(row["trades"]),
                                     carried_trades=int(row["carried_trades"]))
                        self.last = point
                        if point["valid"]:
                            self.last_valid = point
                            self.samples += 1
                            self.peak = max(self.peak if self.peak is not None else point["initial_equity"],
                                            point["equity"])
                            self.drawdown = max(self.drawdown, self.peak - point["equity"])
                            self.points.append([point["source_ms"], point["net_pnl"], point["hold_pnl"]])
                        elif self.points:
                            gap = [point["source_ms"], None, None]
                            # Preserve both ends of an unavailable interval so the
                            # chart can carry the last mark through its full length.
                            if (len(self.points) > 1 and self.points[-1][1] is None
                                    and self.points[-2][1] is None):
                                self.points[-1] = gap
                            else:
                                self.points.append(gap)
                        # The full CSV remains on disk. Retain extrema and gaps for a bounded chart.
                        if len(self.points) > 6000:
                            reduced = [self.points[0]]
                            for index in range(1, len(self.points) - 1, 8):
                                group = self.points[index:index + 8]
                                valid = [row for row in group if row[1] is not None]
                                if len(valid) != len(group):
                                    reduced.extend([group[0], next(row for row in group if row[1] is None), group[-1]])
                                else:
                                    selected = {0, len(group) - 1,
                                                min(range(len(group)), key=lambda i: group[i][1]),
                                                max(range(len(group)), key=lambda i: group[i][1])}
                                    reduced.extend(group[i] for i in sorted(selected))
                            self.points = reduced
                    self.offset = source.tell()
            self.error = None
        except (OSError, ValueError, KeyError, UnicodeError) as error:
            self.error = str(error)

    def snapshot(self):
        return {"points": list(self.points), "last": self.last, "last_valid": self.last_valid,
                "max_drawdown": self.drawdown, "samples": self.samples, "error": self.error,
                "path": str(self.path)}
