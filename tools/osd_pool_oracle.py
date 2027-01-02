#!/usr/bin/env python3
"""Closed, disposable-fixture native oracle for extra owned replicated pools.

Test-only; never product code. It uses the public librados C API (LGPL-2.1,
Ceph 20.2.4 commit 7f793731f1b39eb4f465e960113d2363c311b964) through ctypes
and creates at most two pools named ceph-msgr-owned-pool-1/-2 so that tests can
observe cross-pool, namespace and pool-snapshot behavior independently of the
Go client. create also makes an erasure-coded pool of a closed width: k2m1
(profile ceph-msgr-owned-ec) or k2m2 (isa or jerasure), k3m1 or k4m2 (isa),
each with its own ceph-msgr-owned-ec-<width> profile that is never
overwritten, optionally optimized with its nonprimary shards read back); cleanup removes only what create recorded as created in this run
(osd-pool-claims.json in the output directory): the pools, the CRUSH rule the
MON made with an owned erasure-coded pool and the profiles.

Each mode is declared only beside its handler: a function mode_<name>
marked @oracle_mode, in this file or in its own module
osd_pool_mode_<name>_oracle.py beside it. A mode's description is the comment
or docstring of its handler. Every mode reads one bounded JSON input and
writes one bounded JSON result; native mutations are never retried and
credentials/keys are never copied.
"""
import native_env
import base64
import ctypes as C
import errno
import importlib
import json
import os
import pathlib
import re
import subprocess
import sys
import time

import osd_mutation_oracle as mutation
import osd_objecter_requests_oracle as objecter_requests
import osd_ops_in_flight_oracle as ops_in_flight
import osd_pg_history_oracle as history
import osd_pg_interval_oracle as pg_interval
import osd_shard_history_oracle as shard_history
import osd_xattr_native as xattr
from osd_oracle import Timespec

SOURCE_COMMIT = xattr.SOURCE_COMMIT
HANDLERS = {}
MODE_NAME = re.compile(r"[a-z][a-z0-9]{0,31}")
MODE_MODULE = re.compile(r"osd_pool_mode_([a-z][a-z0-9]{0,31})_oracle")


def oracle_mode(function):
    """Register function, named mode_<name>, as the handler of mode <name>.

    A mode is declared only beside its handler: the decorator line directly
    above `def mode_<name>(`, in this file or in its own module
    osd_pool_mode_<name>_oracle.py next to it. The fixture reads the same
    two lines from the staged sources to admit a requested mode
    (integration/fixture/control_native.go), so no list names the modes.
    """
    name = function.__name__[len("mode_"):]
    if not function.__name__.startswith("mode_") or not MODE_NAME.fullmatch(name):
        raise ValueError("owned-pool oracle mode handler must be named mode_<name>: %r" % function.__name__)
    if name in HANDLERS:
        raise ValueError("owned-pool oracle mode declared twice: %s" % name)
    HANDLERS[name] = function
    return function


RECOVERY_FLAGS = ("norecover", "nobackfill")
RATIO_COMMANDS = (("nearfull", "osd set-nearfull-ratio"), ("backfillfull", "osd set-backfillfull-ratio"), ("full", "osd set-full-ratio"))
SLOTS = (1, 2)
MAX_OUTPUT = 512 << 10
MAX_MON_OUTPUT = 4 << 20
FIXED_MTIME = Timespec(1700000500, 123456789)


def pool_name(slot):
    if type(slot) is not int or slot not in SLOTS:
        raise ValueError("pool slot must be 1 or 2")
    return "ceph-msgr-owned-pool-%d" % slot


def integer(value, low, high, label):
    if type(value) is not int or not low <= value <= high:
        raise ValueError("invalid " + label)
    return value


def b64(value, limit):
    return xattr.binary(value, limit)


def read_input(out):
    return xattr.read_json_bounded(out / "osd-pool-input.json")


def publish(out, result):
    data = json.dumps(result).encode() + b"\n"
    if len(data) > MAX_OUTPUT:
        raise ValueError("pool oracle output exceeds 512 KiB")
    temporary = out / "osd-pool-result.tmp"
    temporary.write_bytes(data)
    os.replace(temporary, out / "osd-pool-result.json")


class ClusterStat(C.Structure):
    _fields_ = [("kb", C.c_uint64), ("kb_used", C.c_uint64), ("kb_avail", C.c_uint64), ("num_objects", C.c_uint64)]


def connect_client(rados, options):
    lib, cluster = rados.lib, C.c_void_p()
    rados.native.check(lib.rados_create2(C.byref(cluster), b"ceph", b"client.test", 0))
    try:
        rados.native.check(lib.rados_conf_read_file(cluster, os.fsencode(rados.root / "ceph.conf")))
        rados.native.check(lib.rados_conf_set(cluster, b"keyring", os.fsencode(rados.root / "keyring")))
        for key, value in options.items():
            rados.native.check(lib.rados_conf_set(cluster, key.encode(), value.encode()))
        rados.native.check(lib.rados_connect(cluster))
    except BaseException:
        lib.rados_shutdown(cluster)
        raise
    return cluster


def write_claim(path, value):
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_bytes(json.dumps(value).encode() + b"\n")
    os.replace(temporary, path)


def history_events(events, limit, description, subject):
    """Require an entire event list, including its terminal marker."""
    label = "native op history of a matched " + subject
    if not isinstance(events, list) or not events or len(events) > limit:
        raise ValueError(label + " has no complete event list")
    names = []
    for event in events:
        name = event.get("event") if isinstance(event, dict) else None
        if not isinstance(name, str) or not name or len(name) > description:
            raise ValueError(label + " has a malformed event")
        names.append(name)
    if names[-1] != "done":
        raise ValueError(label + " does not end with done")
    return names


class Rados:
    def __init__(self, root, native):
        self.native, self.lib, self.root = native, native.lib, root
        p, i, u64, char, s = C.c_void_p, C.c_int, C.c_uint64, C.c_char_p, C.c_size_t
        for name, (args, result) in {
            "mon_command": ([p, C.POINTER(char), s, char, s, C.POINTER(p), C.POINTER(s), C.POINTER(p), C.POINTER(s)], i),
            "buffer_free": ([p], None),
            "mgr_command": ([p, C.POINTER(char), s, char, s, C.POINTER(p), C.POINTER(s), C.POINTER(p), C.POINTER(s)], i),
            "osd_command": ([p, i, C.POINTER(char), s, char, s, C.POINTER(p), C.POINTER(s), C.POINTER(p), C.POINTER(s)], i),
            "ioctx_snap_create": ([p, char], i),
            "ioctx_snap_remove": ([p, char], i),
            "ioctx_snap_lookup": ([p, char, C.POINTER(u64)], i),
            "ioctx_snap_set_read": ([p, u64], None),
            "cluster_stat": ([p, C.POINTER(ClusterStat)], i),
            "ioctx_selfmanaged_snap_create": ([p, C.POINTER(u64)], i),
            "ioctx_selfmanaged_snap_remove": ([p, u64], i),
            "write_full": ([p, char, p, s], i),
        }.items():
            function = getattr(self.lib, "rados_" + name)
            function.argtypes, function.restype = args, result

    def connect(self, timeout=45, mount_timeout=None):
        """Connect a handle; timeout bounds each OSD op (rados_osd_op_timeout).

        rados_connect itself is bounded only by client_mount_timeout (Ceph
        v20.2.4 src/librados/RadosClient.cc connect authenticates with it,
        default 300 s); mount_timeout sets it when the caller states one.
        """
        options = {"rados_osd_op_timeout": str(timeout), "rados_mon_op_timeout": "30"}
        if mount_timeout is not None:
            options["client_mount_timeout"] = str(mount_timeout)
        return connect_client(self, options)

    def mon(self, cluster, command):
        return self._command(self.lib.rados_mon_command, cluster, command)

    def mgr(self, cluster, command):
        return self._command(self.lib.rados_mgr_command, cluster, command)

    def _command(self, function, cluster, command):
        encoded = json.dumps(command, ensure_ascii=False).encode("utf-8")
        commands = (C.c_char_p * 1)(encoded)
        output, diagnostic = C.c_void_p(), C.c_void_p()
        output_length, diagnostic_length = C.c_size_t(), C.c_size_t()
        try:
            code = function(cluster, commands, 1, None, 0, C.byref(output), C.byref(output_length),
                            C.byref(diagnostic), C.byref(diagnostic_length))
            if output_length.value > MAX_MON_OUTPUT or diagnostic_length.value > 64 << 10:
                raise ValueError("native command output exceeds bound")
            text = C.string_at(output, output_length.value) if output.value else b""
            # The daemon's status text explains refusals; it holds no credentials.
            self.last_status = C.string_at(diagnostic, diagnostic_length.value).decode(errors="replace")[:512] if diagnostic.value else ""
            return code, text
        finally:
            if output.value:
                self.lib.rados_buffer_free(output)
            if diagnostic.value:
                self.lib.rados_buffer_free(diagnostic)

    def osd(self, cluster, osd, command, limit):
        """One raw command to one explicit OSD; never resent by this oracle.

        Returns (code, output, status, oversized_length). Output above limit
        is not copied; its native length is reported instead.
        """
        encoded = json.dumps(command, ensure_ascii=False).encode("utf-8")
        commands = (C.c_char_p * 1)(encoded)
        output, diagnostic = C.c_void_p(), C.c_void_p()
        output_length, diagnostic_length = C.c_size_t(), C.c_size_t()
        try:
            code = self.lib.rados_osd_command(cluster, osd, commands, 1, None, 0, C.byref(output), C.byref(output_length),
                                              C.byref(diagnostic), C.byref(diagnostic_length))
            if diagnostic_length.value > 64 << 10:
                raise ValueError("native OSD command status exceeds bound")
            status = C.string_at(diagnostic, diagnostic_length.value).decode(errors="replace")[:512] if diagnostic.value else ""
            if output_length.value > limit:
                return code, b"", status, output_length.value
            text = C.string_at(output, output_length.value) if output.value and output_length.value else b""
            return code, text, status, None
        finally:
            if output.value:
                self.lib.rados_buffer_free(output)
            if diagnostic.value:
                self.lib.rados_buffer_free(diagnostic)

    def ioctx(self, cluster, name, namespace=""):
        io = C.c_void_p()
        self.native.check(self.lib.rados_ioctx_create(cluster, name.encode(), C.byref(io)))
        self.lib.rados_ioctx_set_namespace(io, namespace.encode())
        return io

    def dump(self, cluster):
        code, text = self.mon(cluster, {"prefix": "osd dump", "format": "json"})
        if code < 0:
            raise RuntimeError("native osd dump failed: %d" % code)
        return json.loads(text)


def find_pool(dump, name):
    matches = [p for p in dump["pools"] if p.get("pool_name") == name]
    if len(matches) > 1:
        raise ValueError("ambiguous native pool")
    return matches[0] if matches else None


EC_PROFILE = "ceph-msgr-owned-ec"
# Closed erasure-code widths. k2m1 keeps its original profile name, plugin
# choices and force-set behaviour. A wider width owns a distinct profile that
# is never force-overwritten, so it cannot change the profile another owned
# pool still uses; it names its plugin and, when optimized, its
# nonprimary_shards are read back against the pinned derivation.
EC_WIDTHS = {
    "k2m1": {"profile": EC_PROFILE, "k": 2, "m": 1, "plugins": ("", "jerasure", "isa"), "optimized": True, "force": True},
    "k2m2": {"profile": "ceph-msgr-owned-ec-k2m2", "k": 2, "m": 2, "plugins": ("isa", "jerasure"), "optimized": True, "force": False},
    "k3m1": {"profile": "ceph-msgr-owned-ec-k3m1", "k": 3, "m": 1, "plugins": ("isa",), "optimized": True, "force": False},
    "k4m2": {"profile": "ceph-msgr-owned-ec-k4m2", "k": 4, "m": 2, "plugins": ("isa",), "optimized": True, "force": False},
}
EC_PROFILES = tuple(width["profile"] for width in EC_WIDTHS.values())
# Pinned OSDMonitor::prepare_pool_size: an EC pool's MON-derived min_size.
def ec_min_size(k, m):
    return k + min(1, m - 1)


# Pinned OSDMonitor::enable_pool_ec_optimizations: the data raw shards other
# than the first may not be primary. isa defines no chunk mapping, so raw shard
# and shard are equal; parity shards and shard 0 stay primary-eligible.
def ec_nonprimary_shards(k, optimized):
    return set(range(1, k)) if optimized else set()


def parse_nonprimary(value):
    return {int(n) for n in re.findall(r"[0-9]+", str(value or ""))}


def ec_profile_get(rados, cluster, name):
    code, text = rados.mon(cluster, {"prefix": "osd erasure-code-profile get", "name": name, "format": "json"})
    if code < 0:
        return code, None
    profile = json.loads(text)
    if not isinstance(profile, dict) or not all(type(k) is str and type(v) is str for k, v in profile.items()):
        raise ValueError("invalid native erasure-code profile")
    return code, profile


class UnreadPresence(RuntimeError):
    """A presence read that neither found the object nor reported it absent."""

    def __init__(self, kind, name, code):
        super().__init__("native read of %s %s failed: %d; its presence is unknown" % (kind, name, code))
        self.code = code


def ec_profile_present(rados, cluster, name):
    """Whether the MON reports the profile: a successful read is present,
    ENOENT is absent, and any other reply raises UnreadPresence."""
    code, _ = rados.mon(cluster, {"prefix": "osd erasure-code-profile get", "name": name, "format": "json"})
    if code >= 0:
        return True
    if code == -errno.ENOENT:
        return False
    raise UnreadPresence("erasure-code profile", name, code)


def check_ec_profile(profile, width, plugin):
    """Independent read-back of the owned profile after setting it."""
    if (profile is None or profile.get("k") != str(width["k"]) or profile.get("m") != str(width["m"])
            or profile.get("crush-failure-domain") != "osd" or plugin and profile.get("plugin") != plugin):
        raise RuntimeError("native erasure-code profile differs from the requested width: %r" % (profile,))


def check_ec_rule(rule):
    """An erasure rule that selects independent OSDs (failure domain osd)."""
    steps = rule.get("steps") if isinstance(rule, dict) else None
    if (not isinstance(steps, list) or rule.get("type") != 3
            or not any(isinstance(s, dict) and s.get("op") in ("choose_indep", "chooseleaf_indep") and s.get("type") == "osd" for s in steps)):
        raise RuntimeError("native pool rule is not an OSD-domain erasure rule: %r" % (rule,))


@oracle_mode
def mode_create(rados, cluster, request, out):
    name = pool_name(request["slot"])
    pg = integer(request["pg_num"], 1, 32, "pg_num")
    erasure = request.get("erasure", False)
    if type(erasure) is not bool:
        raise ValueError("erasure must be boolean")
    width_name = request.get("width", "k2m1" if erasure else "")
    if erasure and width_name not in EC_WIDTHS or not erasure and width_name != "":
        raise ValueError("width must be one of %s and needs erasure" % ", ".join(sorted(EC_WIDTHS)))
    width = EC_WIDTHS.get(width_name)
    optimized = request.get("optimized", False)
    if type(optimized) is not bool or optimized and not (erasure and width["optimized"]):
        raise ValueError("optimized must be boolean and needs an erasure width that admits it")
    # Empty keeps the cluster default plugin (isa in Tentacle).
    plugin = request.get("plugin", "")
    if plugin not in ("", "jerasure", "isa") or plugin and not erasure or erasure and plugin not in width["plugins"]:
        raise ValueError("plugin must be one the erasure width admits and needs erasure")
    hashpspool = request["hashpspool"]
    if type(hashpspool) is not bool:
        raise ValueError("hashpspool must be boolean")
    # False leaves an erasure-coded pool as the MON creates it, without
    # allow_ec_overwrites: appends at the stripe boundary only
    # (pg_pool_t::requires_aligned_append). Optimizations need overwrites.
    allow_overwrites = request.get("overwrites", True)
    if type(allow_overwrites) is not bool or not allow_overwrites and (not erasure or optimized or width["force"]):
        raise ValueError("overwrites must be boolean; false needs a non-optimized erasure width with its own profile")
    if find_pool(rados.dump(cluster), name):
        raise RuntimeError("owned pool already exists")
    if erasure and name in crush_rules(rados, cluster):
        # The MON names an erasure-coded pool's own rule after the pool. A
        # rule of that name that predates the pool is not this run's.
        raise RuntimeError("CRUSH rule %s already exists; refusing to reuse it for the owned pool" % name)
    profile_absent = False
    if erasure:
        # OSD failure domain; overwrites need BlueStore. The MON derives the
        # pool's size (k+m) and min_size itself; neither is lowered here.
        size, minimum = width["k"] + width["m"], None
        # A read that is neither present nor absent refuses the create, so
        # the set below never runs against a profile of unknown origin.
        profile_absent = not ec_profile_present(rados, cluster, width["profile"])
        if not width["force"]:
            if not profile_absent:
                raise RuntimeError("owned erasure-code profile %s already exists; refusing to overwrite it" % width["profile"])
            minimum = ec_min_size(width["k"], width["m"])
        elif not profile_absent and width["profile"] not in read_claims(out)["ec_profiles"]:
            # The forced set may only replace a profile this run created.
            raise RuntimeError("erasure-code profile %s exists and this run did not create it; refusing to overwrite it" % width["profile"])
        profile = ["k=%d" % width["k"], "m=%d" % width["m"], "crush-failure-domain=osd"] + (["plugin=" + plugin] if plugin else [])
        setter = {"prefix": "osd erasure-code-profile set", "name": width["profile"], "profile": profile}
        if width["force"]:
            setter["force"] = True
        steps = [setter,
                 {"prefix": "osd pool create", "pool": name, "pg_num": pg, "pgp_num": pg, "pool_type": "erasure", "erasure_code_profile": width["profile"]}]
        if allow_overwrites:
            steps.append({"prefix": "osd pool set", "pool": name, "var": "allow_ec_overwrites", "val": "true"})
        if optimized:
            # Tentacle's optimized EC (OSDMonitor::enable_pool_ec_optimizations):
            # irreversible, restricts which shards may be primary and stores
            # pg_temp primary-first.
            steps.append({"prefix": "osd pool set", "pool": name, "var": "allow_ec_optimizations", "val": "true"})
    else:
        size = integer(request["size"], 1, 3, "size")
        minimum = integer(request["min_size"], 1, size, "min_size")
        steps = [{"prefix": "osd pool create", "pool": name, "pg_num": pg, "pgp_num": pg, "pool_type": "replicated"},
                 {"prefix": "osd pool set", "pool": name, "var": "size", "val": str(size), "yes_i_really_mean_it": True},
                 {"prefix": "osd pool set", "pool": name, "var": "min_size", "val": str(minimum)}]
    ec_profile = None
    for command in steps:
        # What this step may create was absent just before it; whatever of
        # it a successful read shows afterwards is claimed for the cleanup,
        # even when the step reports a failure, and nothing else is. A read
        # that fails claims nothing: the name stays unclaimed and the read
        # error fails the create.
        may_create = []
        if command["prefix"] == "osd erasure-code-profile set" and profile_absent:
            may_create.append(("ec_profiles", width["profile"]))
        if command["prefix"] == "osd pool create":
            may_create += [("pools", name)] + ([("crush_rules", name)] if erasure else [])
        try:
            code, _ = rados.mon(cluster, command)
        finally:
            unread = []
            for kind, item in may_create:
                try:
                    present = claim_present(rados, cluster, kind, item)
                except (RuntimeError, ValueError) as error:
                    unread.append("%s %s (%s)" % (kind, item, error))
                    continue
                if present:
                    record_claim(out, kind, item)
            if unread:
                raise RuntimeError("native pool step %s: presence after the step could not be read, left unclaimed: %s"
                                   % (command["prefix"], "; ".join(unread)))
        if code < 0:
            raise RuntimeError("native pool step %s failed: %d %s" % (command["prefix"], code, rados.last_status))
        if command["prefix"] == "osd erasure-code-profile set":
            code, ec_profile = ec_profile_get(rados, cluster, width["profile"])
            if code < 0:
                raise RuntimeError("native erasure-code profile read-back failed: %d" % code)
            check_ec_profile(ec_profile, width, plugin)
    io = rados.ioctx(cluster, name)
    try:
        # A write blocks until every PG is active; a bounded timeout fails it.
        probe = b"ceph-msgr-owned-pool-probe"
        data = C.create_string_buffer(b"p", 2)
        rados.native.check(rados.lib.rados_write_full(io, probe, data, 1))
        rados.native.check(rados.lib.rados_remove(io, probe))
    finally:
        rados.lib.rados_ioctx_destroy(io)
    pool = find_pool(rados.dump(cluster), name)
    if minimum is None and pool is not None:
        minimum = pool["min_size"]
    if pool is None or bool(pool["flags"] & 1) != hashpspool or pool["size"] != size or pool["min_size"] != minimum or pool["pg_num"] != pg or (pool["type"] == 3) != erasure:
        raise RuntimeError("native pool does not match the requested closed shape: %r" % (
            None if pool is None else {key: pool.get(key) for key in ("type", "size", "min_size", "pg_num", "flags")},))
    overwrites = None
    if erasure:
        code, text = rados.mon(cluster, {"prefix": "osd pool get", "pool": name, "var": "allow_ec_optimizations", "format": "json"})
        # Before Tentacle the MON does not know the variable, and its pools have no nonprimary_shards.
        unknown = (native_env.ORACLE_RELEASE["number"] < 20 and code == -errno.EINVAL and "nonprimary_shards" not in pool
                   and not optimized)
        if not unknown and (code < 0 or json.loads(text).get("allow_ec_optimizations") is not optimized):
            raise RuntimeError("native pool EC optimization state differs: %d %s" % (code, text))
        code, text = rados.mon(cluster, {"prefix": "osd pool get", "pool": name, "var": "allow_ec_overwrites", "format": "json"})
        overwrites = json.loads(text).get("allow_ec_overwrites") if code == 0 else None
        if not width["force"] and (overwrites is not allow_overwrites or pool.get("erasure_code_profile") != width["profile"]
                                   or ("ec_overwrites" in pool.get("flags_names", "").split(",")) is not allow_overwrites):
            raise RuntimeError("native pool overwrite flag or profile differs: %r %r" % (overwrites, pool.get("erasure_code_profile")))
        if not width["force"] and parse_nonprimary(pool.get("nonprimary_shards")) != ec_nonprimary_shards(width["k"], optimized):
            raise RuntimeError("native pool nonprimary_shards %r differ from the pinned derivation for optimized=%r"
                               % (pool.get("nonprimary_shards"), optimized))
    rule = None
    code, text = rados.mon(cluster, {"prefix": "osd crush rule dump", "format": "json"})
    if code == 0:
        rules = [r for r in json.loads(text) if r.get("rule_id") == pool.get("crush_rule")]
        rule = rules[0] if rules else None
    if erasure and not width["force"]:
        check_ec_rule(rule)
    result = {"pool": name, "pool_id": pool["pool"], "flags": pool["flags"], "size": size, "min_size": minimum,
              "pg_num": pg, "epoch": rados.dump(cluster)["epoch"], "pool_type": pool["type"], "crush_rule": rule,
              "ec_optimized": optimized, "nonprimary_shards": pool.get("nonprimary_shards")}
    if erasure:
        result.update(width=width_name, erasure_code_profile=pool.get("erasure_code_profile"), ec_profile=ec_profile,
                      ec_overwrites=overwrites, flag_names=pool.get("flags_names", ""))
    return result


def seed_object(rados, io, name, data, attributes):
    lib, native = rados.lib, rados.native
    code = lib.rados_remove(io, name)
    if code not in (0, -2):
        native.check(code)
    op = lib.rados_create_write_op()
    if not op:
        raise RuntimeError("native seed allocation failed")
    try:
        buffer = C.create_string_buffer(data, len(data) + 1)
        lib.rados_write_op_write_full(op, buffer, len(data))
        actions = [dict(op="set", name=n, value=v, flags=0) for n, v in attributes]
        _, buffers = native.append(op, "write", actions)
        stamp = Timespec(FIXED_MTIME.tv_sec, FIXED_MTIME.tv_nsec)
        native.check(lib.rados_write_op_operate2(op, io, name, C.byref(stamp), 0))
    finally:
        lib.rados_release_write_op(op)


def object_request(request):
    name = xattr.identity(request["object"], "object")
    namespace = request.get("namespace", "")
    xattr.identity(namespace, "namespace", empty=True)
    return name, namespace


def explicit_osd(request):
    """The optional OSD a snapshot asks instead of the bracketed primary."""
    if "osd" not in request:
        return None
    return integer(request["osd"], 0, (1 << 31) - 1, "osd")


SHARD_BEFORE = "osd-shard-history-before.json"
SHARD_CAPTURE = "osd-shard-history-capture.json"
SHARD_DUMP = re.compile(r"osd-shard-history-s[0-7]-(info|log)\.json")


def read_bounded(path, limit):
    with path.open("rb") as file:
        data = file.read(limit + 1)
    if len(data) > limit:
        raise ValueError("%s exceeds %d bytes" % (path.name, limit))
    return data


INTERVAL_SECONDS = 30
INTERVAL_PAUSE = .5


def pg_observer(rados, cluster, request):
    """The owned pool's map entry and the two reads of one PG observation.

    place reads one placement record of the owned object, or says why none
    could be read. observe reads one placement record, sends `pg query` to
    the primary it names (or to the given one when there is no record) and
    reads one more placement record (osd_pg_interval_oracle.observation).
    Neither sends anything that changes the cluster.
    """
    pool = pool_name(request["slot"])
    _, namespace = object_request(request)
    descriptor = find_pool(rados.dump(cluster), pool)
    if descriptor is None:
        raise RuntimeError("owned pool is missing")

    def command(*arguments, timeout):
        return mutation.native_mon_query(rados.lib, cluster, *arguments, timeout=timeout)

    def place():
        try:
            return mutation.collect_placement(command, pool, request["object"], descriptor["pool"], namespace=namespace, timeout=10)
        except (ValueError, RuntimeError) as error:
            # A PG between two intervals has no complete routing record.
            return "no placement: " + str(error)[:160]

    def observe(pgid, primary):
        first = place()
        if isinstance(first, dict):
            pgid, primary = first["pgid"], first["primary_id"]
        code, raw, status, oversized = rados.osd(cluster, primary, {"prefix": "pg", "pgid": pgid, "cmd": "query", "format": "json"},
                                                 pg_interval.MAX_QUERY_BYTES)
        return pg_interval.observation(first, code, raw, status, oversized, place())

    return descriptor, place, observe


# A pinned `rados listwatchers` line (src/tools/rados/rados.cc).
WATCHER_LINE = re.compile(r"watcher=(\S+) client\.([0-9]+) cookie=([0-9]+)")


SERVICE_NAME = re.compile(r"[A-Za-z0-9._-]{1,64}")


def string_map(value, label):
    if type(value) is not dict or len(value) > 16 or not all(
            type(k) is str and type(v) is str and len(k) <= 64 and len(v) <= 256 for k, v in value.items()):
        raise ValueError("invalid " + label)
    return value


def service_dictionary(value, label):
    value = string_map(value, label)
    if any(not k or "\0" in k or "\0" in v for k, v in value.items()):
        raise ValueError("invalid native C string dictionary")
    return b"".join(k.encode() + b"\0" + value[k].encode() + b"\0" for k in sorted(value)) + b"\0"


# The central entry the cleanup opens for pool removal. It is restored to the
# state it had before (absent, or its earlier value), never left behind.
POOL_DELETE_SECTION, POOL_DELETE_OPTION = "mon", "mon_allow_pool_delete"


def json_mon(rados, cluster, command, label):
    code, text = rados.mon(cluster, dict(command, format="json"))
    if code < 0:
        raise RuntimeError("native %s failed: %d" % (label, code))
    return json.loads(text)


def pool_delete_entry(rados, cluster):
    """The MON section's unmasked mon_allow_pool_delete entry, or None."""
    entries = json_mon(rados, cluster, {"prefix": "config dump"}, "config dump")
    found = [e for e in entries if isinstance(e, dict) and e.get("section") == POOL_DELETE_SECTION
             and e.get("name") == POOL_DELETE_OPTION and not e.get("mask")]
    if len(found) > 1:
        raise RuntimeError("native config dump lists %s twice" % POOL_DELETE_OPTION)
    return found[0].get("value") if found else None


def crush_rules(rados, cluster):
    rules = json_mon(rados, cluster, {"prefix": "osd crush rule ls"}, "crush rule ls")
    if not isinstance(rules, list) or not all(type(r) is str for r in rules):
        raise ValueError("invalid native CRUSH rule list")
    return rules


# The objects mode_create created, by kind. mode_create records each one
# only after it observed the object present where it had been absent just
# before the step that created it; mode_cleanup removes only these. The
# record lives in the fixture output directory, which every oracle run of
# the fixture shares.
CLAIMS_FILE = "osd-pool-claims.json"
CLAIM_KINDS = ("pools", "crush_rules", "ec_profiles")
MAX_CLAIMS = 4 << 10


def claimable(kind):
    """The owned names a claim of each kind may hold."""
    return set(EC_PROFILES) if kind == "ec_profiles" else {pool_name(slot) for slot in SLOTS}


def read_claims(out):
    path = pathlib.Path(out) / CLAIMS_FILE
    try:
        with path.open("rb") as file:
            data = file.read(MAX_CLAIMS + 1)
    except FileNotFoundError:
        return {kind: [] for kind in CLAIM_KINDS}
    if len(data) > MAX_CLAIMS:
        raise ValueError("owned-pool claims exceed 4 KiB")
    claims = json.loads(data)
    # A record that is not exactly this shape removes nothing.
    if (not isinstance(claims, dict) or set(claims) != set(CLAIM_KINDS)
            or not all(isinstance(claims[k], list) and all(type(n) is str and n in claimable(k) for n in claims[k]) for k in CLAIM_KINDS)):
        raise ValueError("invalid owned-pool claims")
    return claims


def write_claims(out, claims):
    temporary = pathlib.Path(out) / (CLAIMS_FILE + ".tmp")
    temporary.write_bytes(json.dumps(claims).encode() + b"\n")
    os.replace(temporary, pathlib.Path(out) / CLAIMS_FILE)


def record_claim(out, kind, name):
    claims = read_claims(out)
    if name not in claims[kind]:
        claims[kind].append(name)
        write_claims(out, claims)


def take_claims(out):
    """Read the claims and drop the record before anything is removed, so a
    later cleanup never removes what an earlier test's run left behind."""
    claims = read_claims(out)
    try:
        os.remove(pathlib.Path(out) / CLAIMS_FILE)
    except FileNotFoundError:
        pass
    return claims


def claim_present(rados, cluster, kind, name):
    """Present or absent from a successful native read; a failed read of
    either kind raises instead of answering."""
    if kind == "pools":
        return find_pool(rados.dump(cluster), name) is not None
    if kind == "crush_rules":
        return name in crush_rules(rados, cluster)
    return ec_profile_present(rados, cluster, name)


def remove_owned_pools(rados, cluster, claimed, removed):
    for slot in SLOTS:
        name = pool_name(slot)
        existed = find_pool(rados.dump(cluster), name) is not None
        removed.append({"pool": name, "existed": existed, "claimed": name in claimed})
        if not existed or name not in claimed:
            continue
        code, _ = rados.mon(cluster, {"prefix": "osd pool rm", "pool": name, "pool2": name, "yes_i_really_really_mean_it": True})
        if code < 0:
            raise RuntimeError("native pool removal failed: %d" % code)


@oracle_mode
def mode_cleanup(rados, cluster, request, out):
    """Remove what mode_create claimed in this run and nothing else: the
    owned pools it created, the CRUSH rule the MON created with an owned
    erasure-coded pool and the owned erasure-code profiles it created. Pool
    removal enables the central mon_allow_pool_delete entry only while a
    claimed pool is removed and restores its prior state on every path. An
    owned name present without a claim is reported, never removed, and an
    owned pool of either kind keeps pools_removed false; a survivor is
    reported, not retried. An owned profile whose read fails is reported
    in ec_profiles_unread, apart from survivors."""
    claims = take_claims(out)
    removed = []
    prior = pool_delete_entry(rados, cluster)
    claimed_pools = [p for p in claims["pools"] if find_pool(rados.dump(cluster), p) is not None]
    restored = True
    if claimed_pools:
        try:
            if prior != "true":
                code, _ = rados.mon(cluster, {"prefix": "config set", "who": POOL_DELETE_SECTION, "name": POOL_DELETE_OPTION, "value": "true"})
                if code < 0:
                    raise RuntimeError("native pool deletion could not be enabled: %d" % code)
            remove_owned_pools(rados, cluster, set(claimed_pools), removed)
        finally:
            if prior is None:
                code, _ = rados.mon(cluster, {"prefix": "config rm", "who": POOL_DELETE_SECTION, "name": POOL_DELETE_OPTION})
            elif prior != "true":
                code, _ = rados.mon(cluster, {"prefix": "config set", "who": POOL_DELETE_SECTION, "name": POOL_DELETE_OPTION, "value": prior})
            else:
                code = 0
            # The restore is confirmed by an independent read, not by its code.
            restored = code >= 0 and pool_delete_entry(rados, cluster) == prior
    else:
        remove_owned_pools(rados, cluster, set(), removed)
    # No owned pool may remain, claimed or not: an unclaimed one is a
    # leftover this cleanup leaves, or a create whose claim went missing.
    gone = all(find_pool(rados.dump(cluster), pool_name(slot)) is None for slot in SLOTS)
    present_rules = set(crush_rules(rados, cluster))
    for rule in sorted(set(claims["crush_rules"]) & present_rules):
        rados.mon(cluster, {"prefix": "osd crush rule rm", "name": rule})
    present_rules = set(crush_rules(rados, cluster))
    rules_remaining = sorted(set(claims["crush_rules"]) & present_rules)
    # A claimed profile is unused once the claimed pools are gone. Removal
    # is not retried; a profile still readable afterwards is reported.
    for profile in EC_PROFILES:
        if profile in claims["ec_profiles"]:
            rados.mon(cluster, {"prefix": "osd erasure-code-profile rm", "name": profile})
    # A profile whose read failed is neither a survivor nor gone: it is
    # reported with its code and fails the caller.
    present_profiles, unread_profiles = set(), {}
    for profile in EC_PROFILES:
        try:
            if ec_profile_present(rados, cluster, profile):
                present_profiles.add(profile)
        except UnreadPresence as error:
            unread_profiles[profile] = error.code
    remaining = sorted(present_profiles & set(claims["ec_profiles"]))
    unclaimed = {"pools": sorted(p["pool"] for p in removed if p["existed"] and not p["claimed"]),
                 "crush_rules": sorted(claimable("crush_rules") & present_rules - set(claims["crush_rules"])),
                 "ec_profiles": sorted(present_profiles - set(claims["ec_profiles"]))}
    return {"removed": removed, "claimed": claims, "unclaimed_present": unclaimed, "pools_removed": gone,
            "ec_profiles_remaining": remaining, "ec_profiles_unread": unread_profiles, "crush_rules_remaining": rules_remaining,
            "pool_delete_config_restored": restored, "pool_delete_config_prior": prior}


def load_mode_modules(directory=pathlib.Path(__file__).resolve().parent):
    """Import every osd_pool_mode_<name>_oracle.py beside this file. Each
    module declares exactly its own mode <name> with @oracle_mode."""
    # Run as a script this module is __main__; a mode module's
    # `import osd_pool_oracle` must register into this same module.
    this = sys.modules[__name__]
    sys.modules.setdefault("osd_pool_oracle", this)
    if sys.modules["osd_pool_oracle"] is not this:
        raise RuntimeError("owned-pool oracle loaded twice")
    for path in sorted(directory.glob("osd_pool_mode_*_oracle.py")):
        match = MODE_MODULE.fullmatch(path.stem)
        if match is None:
            raise ValueError("owned-pool oracle mode module name is not osd_pool_mode_<name>_oracle.py: %s" % path.name)
        if path.stem in sys.modules:
            # Its own import is in progress (it imported this module first);
            # its decorator registers the mode when that import continues.
            continue
        before = set(HANDLERS)
        importlib.import_module(path.stem)
        if set(HANDLERS) - before != {match.group(1)}:
            raise ValueError("%s must declare exactly its own mode %s" % (path.name, match.group(1)))


load_mode_modules()


def main(argv):
    if len(argv) != 4 or argv[1] not in HANDLERS:
        raise SystemExit("usage: osd_pool_oracle.py MODE ROOT OUT")
    mode, root, out = argv[1], pathlib.Path(argv[2]), pathlib.Path(argv[3])
    request = {} if mode == "cleanup" else read_input(out)
    version = (out / "daemon-version").read_text().strip()
    native_env.run_release(out, version)
    rados = Rados(root, xattr.Native())
    cluster = rados.connect()
    try:
        result = HANDLERS[mode](rados, cluster, request, out)
    finally:
        rados.lib.rados_shutdown(cluster)
    result.update(schema_version=1, source_commit=SOURCE_COMMIT, mode=mode, fixture_daemon_version=version)
    publish(out, result)


if __name__ == "__main__":
    main(sys.argv)
