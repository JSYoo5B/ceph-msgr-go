import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
from oracle_fakes import Clock, ConfigRados
import osd_pool_oracle  # noqa: F401  (registers the mode modules)
import osd_pool_mode_asyncrecoverycost_oracle as cost


class FakeRados(ConfigRados):
    first_option = "osd_async_recovery_min_cost"
    defaults = {first_option: 100}

    def record(self, command):
        return command["prefix"], command.get("name"), command.get("value")

    def osd(self, cluster, osd, command, limit):
        assert command == {"prefix": "config get", "var": self.first_option, "format": "json"}, command
        return super().osd(cluster, osd, command, limit)


class AsyncRecoveryCost(unittest.TestCase):
    def run_mode(self, rados, out, action):
        clock = Clock()
        return cost.mode_asyncrecoverycost(rados, None, {"action": action}, out, clock=clock, sleep=clock.sleep)["async_recovery_cost"]

    def test_lower_then_restore_the_default(self):
        with tempfile.TemporaryDirectory() as out:
            rados = FakeRados(lag=2)
            lowered = self.run_mode(rados, out, "lower")
            self.assertTrue(lowered["lowered"], lowered["failures"])
            self.assertEqual(lowered["prior"], {"osd_async_recovery_min_cost": None})
            self.assertEqual(lowered["prior_effective"], {str(osd): {"osd_async_recovery_min_cost": 100} for osd in range(4)})
            self.assertEqual(lowered["effective"], {str(osd): {"osd_async_recovery_min_cost": 0} for osd in range(4)})
            self.assertIn(("config set", "osd_async_recovery_min_cost", "0"), rados.commands)
            self.assertTrue((pathlib.Path(out) / cost.CLAIM).exists())
            with self.assertRaises(RuntimeError):
                self.run_mode(rados, out, "lower")
            restored = self.run_mode(rados, out, "restore")
            self.assertTrue(restored["restored"], restored["failures"])
            self.assertEqual(restored["entries"], {"osd_async_recovery_min_cost": None})
            self.assertEqual(restored["effective"], {str(osd): {"osd_async_recovery_min_cost": 100} for osd in range(4)})
            self.assertIn(("config rm", "osd_async_recovery_min_cost", None), rados.commands)
            self.assertFalse((pathlib.Path(out) / cost.CLAIM).exists())
            self.assertFalse(self.run_mode(rados, out, "restore")["restored"])

    def test_restores_a_prior_entry_and_reports_a_refused_set(self):
        with tempfile.TemporaryDirectory() as out:
            rados = FakeRados({("osd", "osd_async_recovery_min_cost"): "40"})
            self.assertTrue(self.run_mode(rados, out, "lower")["lowered"])
            restored = self.run_mode(rados, out, "restore")
            self.assertEqual(restored["entries"], {"osd_async_recovery_min_cost": "40"})
            self.assertTrue(restored["restored"])
        with tempfile.TemporaryDirectory() as out:
            rados = FakeRados(refuse={"config set"})
            lowered = self.run_mode(rados, out, "lower")
            self.assertFalse(lowered["lowered"])
            self.assertEqual(sum(1 for c in rados.commands if c[0] == "config set"), 1)
            # The claim stays for the restore.
            self.assertTrue((pathlib.Path(out) / cost.CLAIM).exists())

    def test_requests(self):
        for request in ({}, {"action": "set"}, {"action": "lower", "value": 0}):
            with self.assertRaises(ValueError):
                cost.mode_asyncrecoverycost(FakeRados(), None, request, "/nonexistent")


if __name__ == "__main__":
    unittest.main()
