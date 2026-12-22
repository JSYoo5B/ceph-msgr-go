"""Run in the pinned disposable Ceph image with writable tools and SDK mounts.

python3 /tools/osd_role_recovery_native_encoder.py --work /work

Keep the final JSON line as the recovery native proof. No Go bytes are inputs.
"""
import argparse
import json
from pathlib import Path

from native_builder import COMMIT, build_role, digest
import struct

HEADER = struct.Struct("<QQHHHIHQBHH")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", required=True, type=Path)
    root = parser.parse_args().work.resolve()
    driver = Path(__file__).resolve()
    result, output = build_role(root, driver.with_suffix(".cc"), driver,
                                driver.stem, "encoded-osd-role-recovery")
    sources = ["src/messages/MOSD" + name + ".h"
               for name in ('PGPush', 'PGPull', 'PGPushReply', 'PGScan', 'PGBackfill')]
    sources.extend(["src/msg/Message.h", "src/osd/osd_types.cc"])
    checkout = root / ("ceph-" + COMMIT)
    result["source_files_sha256"] = {p: digest(checkout / p) for p in sources}
    result["fixtures"] = {}
    for name in ["pull", "push", "reply", "scan1", "scan2", "backfill2", "backfill3", "backfill4"]:
        header = (output / (name + ".header")).read_bytes()
        fields = HEADER.unpack(header)
        result["fixtures"][name] = dict(
            type=fields[2], priority=fields[3], version=fields[4], compat=fields[9],
            tid=fields[1], header_hex=header.hex(),
            front_hex=(output / (name + ".front")).read_bytes().hex(),
            data_hex=(output / (name + ".data")).read_bytes().hex())
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
