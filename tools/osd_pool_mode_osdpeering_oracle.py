"""Owned-pool oracle mode osdpeering: native structures and stock I/O for
a replicated PG whose replica is a Go OSD role.

Test-only; never product code. It serves
integration/osd_role_peering_test.go, whose Go OSD answers the stock
primary's peering and replication on its cluster session, with two actions:

- "templates": the pinned ceph-dencoder's encodings of a default pg_info_t
  and a default PastIntervals (src/tools/ceph-dencoder, osd/osd_types.cc of
  Ceph 20.2.4, commit 7f793731f1b39eb4f465e960113d2363c311b964). A stock
  OSD without a PG answers an INFO query with exactly these: an empty
  pg_info_t of the queried PG and PastIntervals()
  (OSD::handle_pg_query_nopg in ceph/ceph/blob/v20.2.4/src/osd/OSD.cc);
  the test sets the pg_t.
- "io": stock librados writes each of the given payloads to one object of
  the named pool in order (rados_write_full, bounded by
  rados_osd_op_timeout) and reports each return code and the elapsed
  milliseconds, then reads the object back and reports the return code and
  the bytes. The stock primary completes a write only after every acting
  replica's MOSDRepOpReply (ReplicatedBackend::do_repop_reply).

Nothing is resent by this oracle and it judges nothing.
"""
import base64
import ctypes as C
import json
import pathlib
import subprocess
import tempfile
import time

from osd_pool_oracle import oracle_mode

NAME_BOUND = 64
MAX_PAYLOAD = 16 << 10
MAX_WRITES = 8
MAX_TEMPLATE = 64 << 10
TEMPLATES = (("pg_info", "pg_info_t"), ("past_intervals", "PastIntervals"))


def check_request(request):
    action = request.get("action") if isinstance(request, dict) else None
    if action == "maps":
        if set(request) != {"action", "kind", "blob"} or request["kind"] not in ("OSDMap", "OSDMap::Incremental"):
            raise ValueError("invalid map type")
        if not isinstance(request["blob"], str) or not 0 < len(request["blob"]) <= 1 << 20:
            raise ValueError("invalid map blob")
        return
    if action == "templates":
        if set(request) != {"action"}:
            raise ValueError("osdpeering templates takes only action")
        return
    if action != "io" or set(request) != {"action", "pool", "object", "data"}:
        raise ValueError("osdpeering takes action templates, or io with pool, object and data")
    for key in ("pool", "object"):
        if type(request[key]) is not str or not 0 < len(request[key]) <= NAME_BOUND:
            raise ValueError("invalid osdpeering " + key)
    data = request["data"]
    if type(data) is not list or not 0 < len(data) <= MAX_WRITES or any(type(d) is not str or not 0 < len(d) <= MAX_PAYLOAD for d in data):
        raise ValueError("invalid osdpeering data")


def template(type_name, run=subprocess.run):
    """The dencoder's encoding of a default-constructed type_name, its first
    test value. Without a selected value the Umbrella dencoder aborts."""
    with tempfile.TemporaryDirectory(prefix="ceph-msgr-osdpeering-") as work:
        path = pathlib.Path(work) / "encoded"
        proc = run(["ceph-dencoder", "type", type_name, "select_test", "1", "encode", "export", str(path)],
                   stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
        if proc.returncode != 0:
            raise RuntimeError("ceph-dencoder %s failed: %s" % (type_name, proc.stderr.decode(errors="replace")[-256:]))
        if path.stat().st_size > MAX_TEMPLATE:
            raise ValueError("native %s encoding exceeds bound" % type_name)
        return path.read_bytes()


@oracle_mode
def mode_osdpeering(rados, cluster, request, out, run=subprocess.run, clock=time.monotonic):
    """Native templates, or stock writes and a read of one object."""
    check_request(request)
    if request["action"] == "maps":
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "map"
            path.write_bytes(base64.b64decode(request["blob"], validate=True))
            proc = run(["ceph-dencoder", "type", request["kind"], "import", str(path), "decode", "dump_json"],
                       check=True, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
            return {"epoch": json.loads(proc.stdout)["epoch"]}
    if request["action"] == "templates":
        return {"osd_peering": {name: base64.b64encode(template(type_name, run)).decode() for name, type_name in TEMPLATES}}
    lib = rados.lib
    p, s, char = C.c_void_p, C.c_size_t, C.c_char_p
    lib.rados_read.argtypes, lib.rados_read.restype = [p, char, char, s, C.c_uint64], C.c_int
    obj = request["object"].encode()
    io = rados.ioctx(cluster, request["pool"])
    writes = []
    try:
        for payload in request["data"]:
            data = payload.encode()
            started = clock()
            code = lib.rados_write_full(io, obj, data, len(data))
            writes.append({"code": code, "elapsed_ms": int((clock() - started) * 1000)})
        buffer = C.create_string_buffer(MAX_PAYLOAD)
        code = lib.rados_read(io, obj, buffer, MAX_PAYLOAD, 0)
        read = buffer.raw[:code].decode(errors="replace") if code > 0 else ""
    finally:
        lib.rados_ioctx_destroy(io)
    return {"osd_peering": {"writes": writes, "read_code": code, "read": read}}
