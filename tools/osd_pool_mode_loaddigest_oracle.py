"""Owned-pool oracle mode loaddigest: SHA-256 of whole objects in slot 1.

Test-only; never product code. It reads each named object to its end with
rados_read through the stock librados C client and hashes what it returned.
The read is independent of the Go client whose load wrote the objects.
"""
import ctypes as C
import hashlib

from osd_pool_oracle import integer, object_request, oracle_mode, pool_name

MAX_OBJECTS = 32
MAX_SIZE = 4 << 20
CHUNK = 1 << 20


@oracle_mode
def mode_loaddigest(rados, cluster, request, out):
    """Hash every object of exactly the given size; read-only."""
    if set(request) != {"objects", "size"}:
        raise ValueError("loaddigest takes exactly objects and size")
    size = integer(request["size"], 1, MAX_SIZE, "size")
    objects = request["objects"]
    if not isinstance(objects, list) or not 1 <= len(objects) <= MAX_OBJECTS:
        raise ValueError("loaddigest takes 1 to %d objects" % MAX_OBJECTS)
    names = [object_request({"object": name})[0] for name in objects]
    pool = pool_name(1)
    io = rados.ioctx(cluster, pool)
    digests = []
    try:
        buffer = C.create_string_buffer(CHUNK)
        for name in names:
            digest, length = hashlib.sha256(), 0
            while True:
                count = rados.lib.rados_read(io, name, buffer, CHUNK, length)
                rados.native.check(count)
                if count == 0:
                    break
                length += count
                if length > size:
                    raise RuntimeError("native object is longer than the load wrote")
                digest.update(memoryview(buffer)[:count])
            if length != size:
                raise RuntimeError("native object is shorter than the load wrote")
            digests.append(digest.hexdigest())
    finally:
        rados.lib.rados_ioctx_destroy(io)
    return {"pool": pool, "sha256": digests}
