"""PnL curve recovery, invalid quote gaps and chart sampling semantics."""

from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from performance import PerformanceReader


class PerformanceTests(unittest.TestCase):
    def test_unavailable_interval_keeps_its_end_without_inventing_profit(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "equity.csv"
            path.write_text("timestamp_ms,source_ms,valid,initial_equity,equity,net_pnl,hold_pnl,fees,trades,carried_trades\n"
                            "1000,10000,0,100,0,0,0,0,0,0\n"
                            "1200,10200,1,100,110,10,4,1,1,0\n"
                            "1400,10400,0,100,0,0,0,0,0,0\n"
                            "1600,10600,0,100,0,0,0,0,0,0\n"
                            "1800,10800,0,100,0,0,0,0,0,0\n")
            reader = PerformanceReader(path)
            reader.poll()
            value = reader.snapshot()
            self.assertEqual(value["points"], [[10200, 10, 4], [10400, None, None], [10800, None, None]])
            self.assertEqual(value["samples"], 1)
            self.assertEqual(value["max_drawdown"], 0)
            self.assertEqual(value["last_valid"]["net_pnl"], 10)
            self.assertFalse(value["last"]["valid"])
            with path.open("a") as output:
                output.write("2000,11000,1,100,106,6,2,1,2,0\n"
                             "2200,11200,0,100,0,0,0,0,0,0\n")
            reader.poll()
            value = reader.snapshot()
            self.assertEqual(value["points"][-2:], [[11000, 6, 2], [11200, None, None]])
            self.assertEqual(value["samples"], 2)
            self.assertEqual(value["max_drawdown"], 4)
            restored = PerformanceReader(path)
            restored.poll()
            self.assertEqual(restored.snapshot(), value)

    def test_curve_recovers_without_resetting_profit_or_drawdown(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "equity.csv"
            path.write_text("timestamp_ms,source_ms,valid,initial_equity,equity,net_pnl,hold_pnl,fees,trades,carried_trades\n"
                            "1000,10000,1,100,100,0,0,0,0,0\n"
                            "1200,10200,1,100,110,10,4,1,1,0\n"
                            "1400,10400,0,100,110,10,4,1,1,0\n"
                            "1600,10600,1,100,106,6,2,1,2,0\n")
            reader = PerformanceReader(path)
            reader.poll()
            value = reader.snapshot()
            self.assertEqual(value["samples"], 3)
            self.assertEqual(value["max_drawdown"], 4)
            self.assertEqual(value["last_valid"]["net_pnl"], 6)
            self.assertEqual(value["points"][2], [10400, None, None])
            restored = PerformanceReader(path)
            restored.poll()
            self.assertEqual(restored.snapshot(), value)
            # Do not consume a writer's incomplete final row.
            with path.open("a") as output:
                output.write("1800,10800,1,100,105")
            reader.poll()
            self.assertEqual(reader.snapshot()["samples"], 3)
            with path.open("a") as output:
                output.write(",5,1,1,2,0\n")
            reader.poll()
            self.assertEqual(reader.snapshot()["samples"], 4)
            self.assertEqual(reader.snapshot()["max_drawdown"], 5)


if __name__ == "__main__":
    unittest.main()
