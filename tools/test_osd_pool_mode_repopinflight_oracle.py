import unittest

import osd_ops_in_flight_oracle as ops
from osd_pool_mode_repopinflight_oracle import mode_repopinflight, repops


class ReplicaTransactions(unittest.TestCase):
    def test_receiver_uses_the_same_snapshot_validation(self):
        with self.assertRaisesRegex(ValueError, "unknown opsinflight fields"):
            mode_repopinflight(None, None, {"osd": 1, "unexpected": True}, None)

    def test_decoded_identity_version_and_events(self):
        event = {'description': "osd_repop(client.42.3:9 2.a e17/15 2:abc:::dst:head v 17'8, pct=17'6)",
                 'flag_point': 'started', 'events': ['initiated', 'started']}
        got = repops([event], 42, 3, "20.2.6")
        self.assertEqual(len(got), 1)
        self.assertEqual((got[0]['reqid'], got[0]['version'], got[0]['epoch']), ('client.42.3:9', "17'8", 17))
        self.assertEqual(got[0]['events'], event['events'])
        self.assertEqual(repops([event], 42, 4, "20.2.6"), [])
        event['events'].append('commit_sent')
        self.assertIn('commit_sent', repops([event], 42, 3, "20.2.6")[0]['events'])

    def test_older_replica_tails(self):
        for release, field in (("17.2.8", "rollback_to(legacy)"), ("18.2.7", "mlcod"),
                               ("19.2.8", "mlcod"), ("21.2.2", "pct")):
            with self.subTest(release=release):
                event = dict(description=f"osd_repop(client.42.3:9 2.a e17/15 dst v 17'8, "
                                         f"has_updated_hit_set_history, {field}=17'6)",
                             flag_point="started", events=["started"])
                got, = repops([event], 42, 3, release)
                self.assertEqual((got["object"], got["version"]), ("dst", "17'8"))

    def test_undecoded_or_malformed_target_refused(self):
        for description in ['osd_repop(client.42.3:9 2.a e17/15)',
                            "osd_repop(client.42.3:9 2.a e17/15 dst v broken, pct=17'6)"]:
            with self.assertRaisesRegex(ops.OpsError, r"Ceph 20\.2\.6, operation 1: .*not fully decoded: .*osd_repop"):
                repops([dict(description=description)], 42, 3, "20.2.6")


if __name__ == "__main__":
    unittest.main()
