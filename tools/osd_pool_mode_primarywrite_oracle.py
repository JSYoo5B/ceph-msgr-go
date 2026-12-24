"""Submit one full stripe to the Go primary using stock librados."""
import base64
import re

from osd_pool_oracle import oracle_mode


@oracle_mode
def mode_primarywrite(rados, cluster, request, out):
    """Report the native write result without a second submission."""
    if (not isinstance(request, dict) or set(request) != {"pool", "data"}
            or not re.fullmatch(r"ceph-msgr-(primary|ec)-[0-9a-f]{8}", request["pool"])
            or len(request["data"]) != 10924):
        raise ValueError("expected a primary test pool and one stripe")
    data = base64.b64decode(request["data"], validate=True)
    if len(data) != 8192:
        raise ValueError("invalid stripe size")
    io = rados.ioctx(cluster, request["pool"])
    try:
        code = rados.lib.rados_write_full(io, b"primary-write", data, len(data))
        return {"primary_write": code}
    finally:
        rados.lib.rados_ioctx_destroy(io)
