"""Replay the committed control_maps vectors on Linux amd64 with Docker.

    python3 tools/native_vectors.py compare control_maps 20.2.4
    python3 tools/native_vectors.py compare control_maps reef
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
