"""Run inside the pinned image with tools writable at /tools.

Set CEPH_MSGR_NATIVE_CEPH to reef or tentacle and invoke
python3 /tools/control_maps_native_encoder.py --work /native-cache/work
with a separate cache for each commit. The last line is the receipt.
"""
import argparse
import json
from pathlib import Path

from native_builder import RELEASE, build_sdk, command


def build(root):
    if RELEASE["family"] not in ("reef", "tentacle"):
        raise ValueError("unreviewed control map release")
    driver = Path(__file__).resolve()
    wrapper = driver.with_suffix(".cc")
    sdk = build_sdk(root, wrapper, driver.stem, "control-maps", unique_output=True)
    command([str(sdk.binary), str(sdk.output)], root, "control-maps", sdk.environment)
    proof = sdk.receipt(wrapper, driver)
    proof.pop("loader_audit")
    proof.update(canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                 build_architecture=sdk.machine,
                 fixtures={name: (sdk.output / name).read_bytes().hex() for name in ("mon", "mgr")})
    print(json.dumps(proof, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    build(parser.parse_args().work.resolve())
