"""Owned-pool oracle for clusterstat."""
import ctypes as C
from osd_pool_oracle import ClusterStat, oracle_mode


@oracle_mode
def mode_clusterstat(rados, cluster, request, out):
    # rados_cluster_stat uses the same MStatfs request as the Go client's Statfs.
    stat = ClusterStat()
    rados.native.check(rados.lib.rados_cluster_stat(cluster, C.byref(stat)))
    return {"kb": stat.kb, "kb_used": stat.kb_used, "kb_avail": stat.kb_avail, "num_objects": stat.num_objects}
