"""Owned-pool oracle for place."""
import osd_mutation_oracle as mutation
from osd_pool_oracle import find_pool, object_request, oracle_mode, pool_name


@oracle_mode
def mode_place(rados, cluster, request, out):
    pool = pool_name(request["slot"])
    name, namespace = object_request(request)
    dump = rados.dump(cluster)
    descriptor = find_pool(dump, pool)
    if descriptor is None:
        raise RuntimeError("owned pool is missing")

    def command(*arguments, timeout):
        return mutation.native_mon_query(rados.lib, cluster, *arguments, timeout=timeout)

    target = request.get("osd")
    return {"placement": mutation.collect_placement(command, pool, request["object"], descriptor["pool"], namespace=namespace, target_osd=target)}
