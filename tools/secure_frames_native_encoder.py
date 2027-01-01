"""Export deterministic Ceph Messenger v2.1 frames with a synthetic secret."""
import argparse
import json
from pathlib import Path

from native_builder import build_role


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    args = parser.parse_args()
    driver = Path(__file__).resolve()
    proof, output = build_role(args.work.resolve(), driver.with_suffix(".cc"), driver,
                               driver.stem, "encoded-secure")
    del proof["offline_transport_inputs"]
    proof["header_proof_scope"] = "FrameAssembler::assemble_frame with synthetic segments and a fixed connection secret"
    proof["fixtures"] = {str(n): (output / str(n)).read_bytes().hex() for n in (1, 3)}
    print(json.dumps(proof, sort_keys=True))


if __name__ == "__main__":
    main()
