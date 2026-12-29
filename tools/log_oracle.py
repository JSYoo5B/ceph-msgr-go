#!/usr/bin/env python3
"""Append and select one independently generated native Ceph cluster-log entry.

Development-only: retain no other cluster logs or credentials in diagnostics.
The schema comes from pinned LogEntry.dump, not this project's wire decoder.

One librados handle sends the ``log`` append and then the ``log last`` read
over its one MON session, so the MON that confirmed the append answers the
read. Pinned Ceph v20.2.4 serves ``log last`` from whichever MON receives it
(LogMonitor::preprocess_command, src/mon/LogMonitor.cc), and a client
command carries version 0, so PaxosService::dispatch (src/mon/PaxosService.cc)
does not hold it until that MON has applied a newer LogMonitor commit. A
separate client hunts its own MON (MonClient::_add_conns,
src/mon/MonClient.cc) and can reach a peon that has not yet applied the
commit the ``log`` reply already confirmed. The MON of the session has
applied that commit before the reply leaves it: as leader, Paxos::commit_finish
(src/mon/Paxos.cc) refreshes the services, which sends the reply and applies
the new entries, in one dispatch under the monitor lock that no later request
can enter; as a peon, the leader sends the commit and then the routed reply
over the one leader connection, and the peon applies the commit
(Paxos::handle_commit) before it relays the reply. Only a session fault
between the commands moves the read to another MON (MonClient resends on its
new session); the exactly-one check still refuses a missing or repeated
entry. A named-target ``mon_command`` is no
alternative: it is a Tell (MCommand) that the MON hands to its admin socket,
which has no ``log`` command.

The read asks for every cluster-channel entry the MON retains, not for the
last few. ``log last`` picks the newest ``num`` entries of the channel before
it filters them, so a burst of health messages committed between the two
commands pushes the sentinel out of a short tail. The MON prunes a channel to
its newest mon_log_max entries (LogMonitor::encode_pending), 10000 by default
and in this fixture. That makes TAIL the bound of the reply as well: an entry
that such a tail misses is one the MON itself no longer has to keep. The same
holds for v19.2.8, v20.2.4, v20.2.6 and v21.2.2.

Run under an external timeout: pinned Python mon_command ignores its timeout
argument.
"""

import json
import pathlib
import re
import sys


TAIL = 10000  # mon_log_max
LIMIT = 8 * 1024 * 1024  # of TAIL entries, which take a few hundred bytes each


def check_sentinel(sentinel):
    if not re.fullmatch(r"ceph-msgr-log-oracle-[0-9a-f]{32}", sentinel):
        raise ValueError("invalid native log oracle sentinel")


def native_tail(client, sentinel):
    """Append the sentinel and read the retained cluster channel on one session."""
    check_sentinel(sentinel)
    code, _, _ = client.mon_command(json.dumps({"prefix": "log", "logtext": [sentinel]}), b"")
    if code != 0:
        raise ValueError("native log oracle append returned code " + str(code))
    code, data, _ = client.mon_command(
        json.dumps({"prefix": "log last", "num": TAIL, "channel": "cluster", "format": "json"}), b"")
    if code != 0:
        raise ValueError("native log oracle tail returned code " + str(code))
    return data


def select_entry(data, sentinel):
    if len(data) > LIMIT:
        raise ValueError("native log oracle exceeds its metadata limit")
    check_sentinel(sentinel)
    try:
        entries = json.loads(data)
    except (ValueError, UnicodeError):
        raise ValueError("native log oracle is invalid JSON") from None
    if not isinstance(entries, list) or len(entries) > TAIL:
        raise ValueError("native log oracle requires a bounded entry array")
    matched = [entry for entry in entries if isinstance(entry, dict) and entry.get("message") == sentinel]
    if len(matched) != 1:
        raise ValueError("native log oracle requires exactly one sentinel entry")
    entry = matched[0]
    if (entry.get("name") != "client.test" or entry.get("priority") != "[INF]"
            or entry.get("channel") != "cluster" or type(entry.get("seq")) is not int
            or entry["seq"] != 0 or not isinstance(entry.get("rank"), str)
            or not re.fullmatch(r"client\.(?:\?|[0-9]{1,19})", entry["rank"])):
        raise ValueError("native log oracle lost the injected client entry")
    if entry["rank"] != "client.?" and int(entry["rank"].split(".")[1]) >= 1 << 63:
        raise ValueError("native log oracle client rank is out of range")
    if (not isinstance(entry.get("stamp"), str)
            or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}\.[0-9]{6,9}(?:[+-][0-9]{4}|Z)", entry["stamp"])):
        raise ValueError("native log oracle requires the original timestamp")
    addrs = entry.get("addrs")
    if (not isinstance(addrs, dict) or not isinstance(addrs.get("addrvec"), list)
            or not 1 <= len(addrs["addrvec"]) <= 64):
        raise ValueError("native log oracle requires source address metadata")
    for address in addrs["addrvec"]:
        if (not isinstance(address, dict) or address.get("type") not in ("v1", "v2", "any")
                or not isinstance(address.get("addr"), str) or not address["addr"]
                or len(address["addr"]) > 128 or type(address.get("nonce")) is not int
                or not 0 <= address["nonce"] < 1 << 32):
            raise ValueError("native log oracle has invalid source address metadata")
    return {"sentinel": sentinel, "entry": entry}


def main():
    output = pathlib.Path(sys.argv[1])
    fixture_root = pathlib.Path(sys.argv[2])
    sentinel = (output / "log-oracle-sentinel.txt").read_text().strip()
    import rados

    with rados.Rados(name="client.test", conffile=str(fixture_root / "ceph.conf"),
                     conf={"keyring": str(fixture_root / "keyring")}) as client:
        data = native_tail(client, sentinel)
    oracle = select_entry(data, sentinel)
    (output / "log-oracle.json").write_text(json.dumps(oracle, indent=2) + "\n")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError) as error:
        raise SystemExit(str(error)) from None
