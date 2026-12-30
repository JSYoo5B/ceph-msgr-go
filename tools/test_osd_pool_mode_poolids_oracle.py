import json
import unittest

import osd_pool_mode_poolids_oracle as poolids


class FakeRados:
    last_status = ""

    def __init__(self, epoch):
        self.epoch, self.commands = epoch, []

    def mon(self, cluster, command):
        self.commands.append(command)
        return 0, json.dumps({"epoch": self.epoch, "pools": [{"pool": 3, "pool_name": "delete"}, {"pool": 7, "pool_name": ""}]}).encode()


class PoolIDsTest(unittest.TestCase):
    def test_lists_the_pools_of_the_named_map(self):
        for request in ({}, {"epoch": 41}):
            rados = FakeRados(41)
            result = poolids.mode_poolids(rados, None, request, None)
            self.assertEqual(result, {"epoch": 41, "pool_names": {"3": "delete", "7": ""}})
            self.assertEqual(rados.commands[0].get("epoch"), request.get("epoch"))

    def test_refuses_another_map_and_unknown_input(self):
        with self.assertRaises(RuntimeError):
            poolids.mode_poolids(FakeRados(42), None, {"epoch": 41}, None)
        for request in ({"epoch": 0}, {"epoch": "41"}, {"slot": 1}):
            with self.assertRaises(ValueError):
                poolids.mode_poolids(FakeRados(41), None, request, None)


if __name__ == "__main__":
    unittest.main()
