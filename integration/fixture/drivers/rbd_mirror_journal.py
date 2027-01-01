import rados
import rbd
import sys

with open("/tmp/rbd-mirror-jpatch", "rb") as patch:
    data = patch.read()
with rados.Rados(conffile="", conf={"client_mount_timeout": "30"}) as cluster:
    with cluster.open_ioctx(sys.argv[1]) as io:
        with rbd.Image(io, sys.argv[2]) as image:
            if image.write(data, int(sys.argv[3])) != len(data):
                sys.exit(1)
            image.flush()
