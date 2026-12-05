#!/usr/bin/env python3
"""Closed, test-only native ServiceMap reads bound to one named MON.

The ServiceMap lifecycle cell records the ServiceMap each MON holds
(integration/fixture/service_map_lifecycle_state.go). A native client given
only one MON's addresses is not bound to that MON: once it has received the
MonMap it may hunt to any MON of that map (pinned MonClient::handle_monmap and
MonClient::_reopen_session, ceph/ceph/blob/v20.2.4/src/mon/MonClient.cc), so
a read labelled with the bootstrap MON can come from another one. A named
``tell`` has its own connection, but the pinned MON serves a tell only through
its admin socket commands (Monitor::handle_tell_command), which have no
``status``.

This worker reads ``status`` (the same command and MON handler as before)
over a handle bound to one MON's rank:

  1. A fresh unbound handle reads ``mon dump`` and then ``mon getmap`` at that
     dump's epoch E: the named MON's rank R in exactly that map, and the map.
  2. The bound handle starts from that map (``monmap``, which the pinned
     MonMap::build_initial prefers to ``mon_host``) and sets
     ``mon_client_target_rank`` to R. Every session the pinned MonClient opens
     or reopens, bootstrap and hunting included, then goes to rank R only, so
     a lost session is retried at R and never at another MON.
  3. The reply's own MonMap epoch is kept. The caller attributes a read to the
     named MON only when it equals E, the map in which R names it; otherwise a
     changed map could have renumbered the ranks.

Modes:

  query <fixture_root> <mon>
           one bound ``status`` read, with the binding and the read's
           interval, written to standard output.
  interrupt <fixture_root> <output> <token> <mon>
           the provenance control (integration/fixture/service_map_mon_binding.go):
           a bound handle and a reference handle given only the MON's
           addresses (the former per-MON read) each connect and read
           ``status``; then ``service-map-mon-binding.<token>.ready`` is
           written to the output directory, and after the caller stopped the
           MON and wrote ``resume`` to standard input both read again. The
           four reads go to standard output.

Only ``status``, ``mon dump`` and ``mon getmap`` are sent, as client.test.
Of a ``status`` reply only its ``monmap`` and ``servicemap`` sections are
kept. The map file lives in a private temporary directory removed on exit.
Run every mode under an external timeout. Every handle also bounds its
connect with ``client_mount_timeout`` and each MON command with
``rados_mon_op_timeout``. The pinned Python binding ignores the timeout
argument of ``Rados.connect`` (src/pybind/rados/rados.pyx), and the pinned
RadosClient::connect gives its bootstrap MonClient and then its own MonClient
each ``client_mount_timeout`` (default 300 s) to authenticate, so without the
option a handle bound to a stopped MON ran into the caller's external timeout.
"""

import datetime
import json
import os
import pathlib
import re
import sys
import tempfile
import threading


MODES = ("query", "interrupt")
MON_NAME = re.compile(r"[a-z0-9][a-z0-9_.-]{0,62}")
TOKEN = re.compile(r"[0-9a-f]{32}")
# Seconds a command may wait (rados_mon_op_timeout) and each of a handle's
# two MonClient authentications may take while it connects
# (client_mount_timeout).
OP_TIMEOUT = 15
CONNECT_TIMEOUT = 10
STATUS_SECTIONS = ("monmap", "servicemap")
ERROR_BYTES = 200


class BindingError(Exception):
    pass


def stamp():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def describe(error):
    return ("%s: %s" % (type(error).__name__, error))[:ERROR_BYTES]


def validate(mode, args):
    if mode == "query" and len(args) == 2:
        root, mon = args
        token = output = None
    elif mode == "interrupt" and len(args) == 4:
        root, output, token, mon = args
        if not TOKEN.fullmatch(token):
            raise ValueError("Invalid MON binding token")
        output = pathlib.Path(output)
    else:
        raise ValueError("Invalid MON binding request")
    if not MON_NAME.fullmatch(mon):
        raise ValueError("Invalid MON name")
    return pathlib.Path(root), output, token, mon


def bind(dump, name):
    """The epoch of a ``mon dump`` and name's rank and address vector in it."""
    epoch = dump.get("epoch") if isinstance(dump, dict) else None
    mons = dump.get("mons") if isinstance(dump, dict) else None
    if type(epoch) is not int or epoch <= 0 or not isinstance(mons, list):
        raise BindingError("mon dump without an epoch and members")
    matches = [m for m in mons if isinstance(m, dict) and m.get("name") == name]
    if len(matches) != 1:
        raise BindingError("mon.%s is not once in monmap e%d" % (name, epoch))
    mon = matches[0]
    rank = mon.get("rank")
    vector = (mon.get("public_addrs") or {}).get("addrvec") if isinstance(mon.get("public_addrs"), dict) else None
    if type(rank) is not int or rank < 0 or not isinstance(vector, list) or not vector:
        raise BindingError("mon.%s has no rank or addresses in monmap e%d" % (name, epoch))
    addresses = []
    for a in vector:
        if (not isinstance(a, dict) or not isinstance(a.get("type"), str) or not isinstance(a.get("addr"), str)
                or type(a.get("nonce")) is not int):
            raise BindingError("mon.%s has a malformed address in monmap e%d" % (name, epoch))
        addresses.append("%s:%s/%d" % (a["type"], a["addr"], a["nonce"]))
    return epoch, rank, "[" + ",".join(addresses) + "]"


def unbound_conf(root):
    # Every handle's own bounds; ceph.conf names all MONs.
    return {"keyring": str(root / "keyring"), "client_mount_timeout": str(CONNECT_TIMEOUT),
            "rados_mon_op_timeout": str(OP_TIMEOUT)}


def bound_conf(root, monmap, rank):
    return dict(unbound_conf(root), monmap=str(monmap), mon_client_target_rank=str(rank))


def reference_conf(root, addresses):
    # The former per-MON read: `ceph -m <the MON's addresses> status`.
    return dict(unbound_conf(root), mon_host=addresses)


def reduce_status(code, payload, status):
    if code != 0:
        return {"code": code, "error": (status or "")[:ERROR_BYTES]}
    try:
        reply = json.loads(payload)
    except ValueError as error:
        return {"code": code, "error": describe(error)}
    if not isinstance(reply, dict):
        return {"code": code, "error": "status reply is not an object"}
    return {"code": 0, "status": {section: reply.get(section) for section in STATUS_SECTIONS}}


class Native:
    """Production boundary: librados handles as client.test."""

    def __init__(self, root):
        self.root = root

    def open(self, conf):
        import rados

        client = rados.Rados(name="client.test", conffile=str(self.root / "ceph.conf"), conf=conf)
        try:
            client.connect()
        except BaseException:
            client.shutdown()
            raise
        return client

    def command(self, client, command):
        return client.mon_command(json.dumps(command), b"")

    def close(self, client):
        client.shutdown()


def fetch_binding(native, mon, directory):
    """Binds mon in a fresh map. Returns the binding record, the map path and
    the MON's addresses; the record carries an error instead when unbound."""
    record = {"started": stamp()}
    try:
        client = native.open(unbound_conf(native.root))
        try:
            code, payload, status = native.command(client, {"prefix": "mon dump", "format": "json"})
            if code != 0:
                raise BindingError("mon dump code=%d %s" % (code, (status or "")[:ERROR_BYTES]))
            epoch, rank, addresses = bind(json.loads(payload), mon)
            code, monmap, status = native.command(client, {"prefix": "mon getmap", "epoch": epoch})
            if code != 0 or not monmap:
                raise BindingError("mon getmap e%d code=%d %s" % (epoch, code, (status or "")[:ERROR_BYTES]))
        finally:
            native.close(client)
        path = directory / "monmap"
        path.write_bytes(monmap)
    except Exception as error:
        record.update(ended=stamp(), error=describe(error))
        return record, None, None
    record.update(ended=stamp(), monmap_epoch=epoch, rank=rank)
    return record, path, addresses


def read_status(native, client):
    record = {"started": stamp()}
    try:
        record.update(reduce_status(*native.command(client, {"prefix": "status", "format": "json"})))
    except Exception as error:
        record["error"] = describe(error)
    record["ended"] = stamp()
    return record


def query(native, mon, directory):
    binding, path, _ = fetch_binding(native, mon, directory)
    if path is None:
        return {"binding": binding, "query": None}
    started = stamp()
    try:
        client = native.open(bound_conf(native.root, path, binding["rank"]))
    except Exception as error:
        return {"binding": binding, "query": {"started": started, "ended": stamp(), "error": describe(error)}}
    try:
        record = read_status(native, client)
    finally:
        native.close(client)
    record["started"] = started
    return {"binding": binding, "query": record}


def concurrently(native, clients):
    records = {}

    def run(name, client):
        records[name] = read_status(native, client)

    threads = [threading.Thread(target=run, args=item) for item in clients.items()]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return records


def interrupt(native, mon, directory, ready, resume):
    """The provenance control. ready() publishes readiness; resume() returns
    once the caller stopped the MON."""
    binding, path, addresses = fetch_binding(native, mon, directory)
    result = {"binding": binding}
    if path is None:
        result["error"] = "binding unread"
        return result
    clients = {}
    try:
        for name, conf in (("bound", bound_conf(native.root, path, binding["rank"])),
                           ("reference", reference_conf(native.root, addresses))):
            clients[name] = native.open(conf)
        result["before"] = concurrently(native, clients)
        result["ready"] = stamp()
        ready()
        if not resume():
            result["error"] = "resume was not requested"
            return result
        result["resumed"] = stamp()
        result["after"] = concurrently(native, clients)
    except Exception as error:
        result["error"] = describe(error)
    finally:
        for client in clients.values():
            native.close(client)
    return result


def atomic_write(path, value):
    temporary = path.with_name(path.name + ".pending")
    temporary.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def main(argv, native_factory=Native, stdin=sys.stdin, stdout=sys.stdout):
    if len(argv) < 2 or argv[1] not in MODES:
        raise ValueError("Invalid MON binding mode")
    root, output, token, mon = validate(argv[1], argv[2:])
    native = native_factory(root)
    with tempfile.TemporaryDirectory(prefix="ceph-msgr-mon-binding-") as directory:
        directory = pathlib.Path(directory)
        if argv[1] == "query":
            result = query(native, mon, directory)
        else:
            marker = output / ("service-map-mon-binding.%s.ready" % token)
            try:
                result = interrupt(native, mon, directory,
                                   lambda: atomic_write(marker, {"ready": stamp()}),
                                   lambda: stdin.readline(64) == "resume\n")
            finally:
                marker.unlink(missing_ok=True)
    stdout.write(json.dumps(result, sort_keys=True, separators=(",", ":")) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
