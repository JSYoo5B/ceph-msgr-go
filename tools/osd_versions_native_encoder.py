"""Run inside the pinned image with tools writable at /tools.

Set CEPH_MSGR_NATIVE_CEPH to umbrella or tentacle and invoke
python3 /tools/osd_versions_native_encoder.py --work /native-cache/work
with a separate cache for each commit. The last line is the receipt.
"""
import argparse
import json
from pathlib import Path

from native_builder import RELEASE, build_sdk, command

FIXTURES = ("history", "stats", "recovery", "ec_read", "ec_read_reply", "ec_read_reply_data")


def build(root):
    if RELEASE["family"] not in ("umbrella", "tentacle"):
        raise ValueError("unreviewed OSD structure release")
    driver = Path(__file__).resolve()
    wrapper = driver.with_suffix(".cc")
    sdk = build_sdk(root, wrapper, driver.stem, "osd-versions", unique_output=True)
    command([str(sdk.binary), str(sdk.output)], root, "osd-versions", sdk.environment)
    proof = sdk.receipt(wrapper, driver)
    proof.pop("loader_audit")
    proof.update(native_structure_encode_verified=True, native_payload_decoder_verified=True,
                 build_architecture=sdk.machine,
                 fixtures={name: (sdk.output / name).read_bytes().hex() for name in FIXTURES})
    print(json.dumps(proof, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    build(parser.parse_args().work.resolve())
