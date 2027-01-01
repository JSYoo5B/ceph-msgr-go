"""Owned-pool oracle for seed."""
import osd_xattr_native as xattr
from osd_pool_oracle import b64, object_request, oracle_mode, pool_name, seed_object


@oracle_mode
def mode_seed(rados, cluster, request, out):
    pool = pool_name(request["slot"])
    name, namespace = object_request(request)
    data = b64(request["data"], 1 << 20)
    attributes = []
    for item in request["attributes"]:
        if set(item) != {"name", "value"}:
            raise ValueError("invalid seed attribute")
        attributes.append((xattr.checked_name(b64(item["name"], xattr.MAX_NAME)), b64(item["value"], xattr.MAX_VALUE)))
    if len(attributes) > 16:
        raise ValueError("too many seed attributes")
    io = rados.ioctx(cluster, pool, namespace)
    try:
        seed_object(rados, io, name, data, sorted(attributes))
        return {"pool": pool, "object": request["object"], "state": rados.native.snapshot(io, name, [])}
    finally:
        rados.lib.rados_ioctx_destroy(io)
