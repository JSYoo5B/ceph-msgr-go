import copy
import json
import unittest

import log_oracle


SENTINEL = "ceph-msgr-log-oracle-" + "a" * 32


def native_entry():
    # Independently specified pinned LogEntry.dump fields. A native client
    # source can retain unknown rank (-1), rendered as client.?.
    return {"name": "client.test", "rank": "client.?",
            "addrs": {"addrvec": [{"type": "any", "addr": "[::1]:0", "nonce": 29}]},
            "stamp": "2026-10-02T12:55:01.682887+0000", "seq": 0,
            "channel": "cluster", "priority": "[INF]", "message": SENTINEL}


def other_entry(number):
    return {**native_entry(), "name": "mon.a", "rank": "mon.0", "seq": number,
            "priority": "[WRN]", "message": "unrelated health detail " + str(number)}


class NativeLogOracleTests(unittest.TestCase):
    def check(self, entries, sentinel=SENTINEL):
        return log_oracle.select_entry(json.dumps(entries).encode(), sentinel)

    def test_selects_only_unique_native_sentinel(self):
        entry = native_entry()
        other = {"message": "unrelated server log must not be persisted"}
        self.assertEqual(self.check([other, entry]), {"sentinel": SENTINEL, "entry": entry})
        self.assertNotIn(other["message"], json.dumps(self.check([other, entry])))

    def test_numeric_and_unknown_client_ranks(self):
        for rank in ("client.?", "client.0", "client.9223372036854775807"):
            with self.subTest(rank=rank):
                entry = native_entry()
                entry["rank"] = rank
                self.assertEqual(self.check([entry])["entry"]["rank"], rank)

    def test_missing_duplicate_and_wrong_shapes(self):
        entry = native_entry()
        for value in (None, {}, {"tail": [entry]}, [], [entry, entry],
                      [entry] + [{}] * log_oracle.TAIL):
            with self.subTest(shape=type(value).__name__):
                with self.assertRaises(ValueError):
                    self.check(value)

    def test_native_fields_reject_invalid_identity_and_types(self):
        for key, value in (("name", "client.other"), ("rank", "mon.1"),
                           ("rank", "client.9223372036854775808"),
                           ("rank", "client.-1"), ("rank", None),
                           ("priority", "[ERR]"), ("channel", "audit"),
                           ("seq", True), ("seq", 1), ("stamp", None),
                           ("stamp", "truncated")):
            with self.subTest(key=key, value=value):
                entry = native_entry()
                entry[key] = value
                with self.assertRaises(ValueError):
                    self.check([entry])

    def test_source_addresses_are_bounded_and_typed(self):
        bad = [None, {}, {"addrvec": []}, {"addrvec": [None]},
               {"addrvec": [native_entry()["addrs"]["addrvec"][0]] * 65}]
        for key, value in (("type", "invalid"), ("addr", None), ("addr", ""),
                           ("addr", "x" * 129), ("nonce", True),
                           ("nonce", -1), ("nonce", 1 << 32)):
            address = copy.deepcopy(native_entry()["addrs"]["addrvec"][0])
            address[key] = value
            bad.append({"addrvec": [address]})
        for addresses in bad:
            entry = native_entry()
            entry["addrs"] = addresses
            with self.assertRaises(ValueError):
                self.check([entry])

    def test_ipv4_v1_source_metadata_remains_raw(self):
        entry = native_entry()
        entry["addrs"] = {"addrvec": [{"type": "v1", "addr": "127.0.0.1:0", "nonce": 0}]}
        self.assertEqual(self.check([entry])["entry"]["addrs"], entry["addrs"])

    def test_entry_and_byte_limits_admit_their_last_value(self):
        entries = [other_entry(n) for n in range(log_oracle.TAIL - 1)] + [native_entry()]
        data = json.dumps(entries).encode()
        self.assertLess(len(data), log_oracle.LIMIT)
        full = data + b" " * (log_oracle.LIMIT - len(data))
        self.assertEqual(log_oracle.select_entry(full, SENTINEL)["entry"], native_entry())
        with self.assertRaisesRegex(ValueError, "metadata limit"):
            log_oracle.select_entry(full + b" ", SENTINEL)
        with self.assertRaisesRegex(ValueError, "bounded entry array"):
            self.check(entries + [other_entry(0)])

    def test_malformed_size_and_error_payload_redaction(self):
        for data in (b"{", b"\xff", b"[]" + b" " * log_oracle.LIMIT,
                     b'{"message":"secret-key-sentinel"}'):
            with self.assertRaises(ValueError) as error:
                log_oracle.select_entry(data, SENTINEL)
            self.assertNotIn("secret-key-sentinel", str(error.exception))

    def test_sentinel_requires_generated_uuid_shape(self):
        for sentinel in ("", SENTINEL[:-1], SENTINEL + "x", "secret-key-sentinel"):
            with self.assertRaises(ValueError) as error:
                self.check([native_entry()], sentinel)
            self.assertNotIn("secret-key-sentinel", str(error.exception))


class LaggingMonitors:
    """MONs where only the MON that confirmed an append has applied it yet.

    A Session is one client's MON session; a read at any other MON misses the
    entry, which is the startup race of two separately hunting clients. burst
    is how many newer entries are committed between the append and the read."""

    def __init__(self, entry, burst=0):
        self.entries = [other_entry(n) for n in range(30)] + [entry]
        self.entries += [other_entry(n) for n in range(burst)]
        self.applied = set()


class Session:
    def __init__(self, monitors, mon):
        self.monitors, self.mon, self.calls = monitors, mon, []

    def mon_command(self, command, inbuf, timeout=0, target=None):
        request = json.loads(command)
        self.calls.append((request, inbuf, target))
        if target is not None:
            # Pinned librados sends a named target as a Tell to the MON's
            # admin socket, which has no log command.
            return -22, b"", "invalid command"
        if request["prefix"] == "log":
            self.monitors.applied.add(self.mon)
            return 0, b"", ""
        # The MON picks the newest num entries of the channel, 20 by default.
        entries = self.monitors.entries if self.mon in self.monitors.applied else []
        return 0, json.dumps(entries[-request.get("num", 20):]).encode(), ""


class NativeTailTests(unittest.TestCase):
    def test_append_and_tail_use_one_session(self):
        session = Session(LaggingMonitors(native_entry()), "b")
        data = log_oracle.native_tail(session, SENTINEL)
        self.assertEqual(log_oracle.select_entry(data, SENTINEL)["entry"], native_entry())
        self.assertEqual(session.calls, [
            ({"prefix": "log", "logtext": [SENTINEL]}, b"", None),
            ({"prefix": "log last", "num": 10000, "channel": "cluster", "format": "json"}, b"", None),
        ])

    def test_burst_before_the_read_keeps_the_sentinel(self):
        # A tail of 20 would lose the sentinel to the 20th newer entry.
        for burst in (19, 20, 21, 1000, log_oracle.TAIL - 1):
            with self.subTest(burst=burst):
                data = log_oracle.native_tail(Session(LaggingMonitors(native_entry(), burst), "a"), SENTINEL)
                self.assertEqual(log_oracle.select_entry(data, SENTINEL),
                                 {"sentinel": SENTINEL, "entry": native_entry()})

    def test_entry_older_than_the_retained_channel_is_missing(self):
        data = log_oracle.native_tail(Session(LaggingMonitors(native_entry(), log_oracle.TAIL), "a"), SENTINEL)
        with self.assertRaisesRegex(ValueError, "exactly one sentinel entry"):
            log_oracle.select_entry(data, SENTINEL)

    def test_missing_and_repeated_entries_fail_across_a_burst(self):
        for name, change in (("missing", lambda entries: entries.remove(native_entry())),
                             ("repeated", lambda entries: entries.insert(0, native_entry()))):
            with self.subTest(name=name):
                monitors = LaggingMonitors(native_entry(), 21)
                change(monitors.entries)
                data = log_oracle.native_tail(Session(monitors, "a"), SENTINEL)
                with self.assertRaisesRegex(ValueError, "exactly one sentinel entry"):
                    log_oracle.select_entry(data, SENTINEL)

    def test_read_from_another_mon_is_what_the_oracle_rejects(self):
        # The startup failure: the append confirmed through one client's MON,
        # the tail read by another client at a MON that has not applied it.
        monitors = LaggingMonitors(native_entry())
        Session(monitors, "b").mon_command(json.dumps({"prefix": "log", "logtext": [SENTINEL]}), b"")
        _, data, _ = Session(monitors, "c").mon_command(json.dumps({"prefix": "log last"}), b"")
        with self.assertRaisesRegex(ValueError, "exactly one sentinel entry"):
            log_oracle.select_entry(data, SENTINEL)

    def test_command_errors_and_invalid_sentinel_send_nothing_further(self):
        for failing in ("log", "log last"):
            with self.subTest(failing=failing):
                session = Session(LaggingMonitors(native_entry()), "a")
                answer = session.mon_command

                def refuse(command, inbuf, timeout=0, target=None):
                    code, data, status = answer(command, inbuf, timeout, target)
                    return (-22 if json.loads(command)["prefix"] == failing else code), data, status

                session.mon_command = refuse
                with self.assertRaises(ValueError):
                    log_oracle.native_tail(session, SENTINEL)
                self.assertEqual(len(session.calls), 1 if failing == "log" else 2)
        session = Session(LaggingMonitors(native_entry()), "a")
        with self.assertRaises(ValueError):
            log_oracle.native_tail(session, "secret-key-sentinel")
        self.assertEqual(session.calls, [])

if __name__ == "__main__":
    unittest.main()
