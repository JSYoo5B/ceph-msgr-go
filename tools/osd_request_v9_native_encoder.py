#!/usr/bin/env python3
"""Development-only native MOSDOp v9 (empty OTEL only) encoder/decoder builder for an owned disposable container.

The native C++ wrapper includes unchanged LGPL-2.1 Ceph source headers from the
pinned commit; it does not copy the implementation. Generated Ceph configuration
must come from the official CMake build rather than invented ABI definitions.
This script performs no socket capture, interception, or product-module edits.
"""
import argparse
import hashlib
import json
import pathlib
import re
from native_features import FEATURES as OSD_MASKS
from native_builder import SELECTION, COMMIT, HEADER, IMAGE, build_sdk, command


FEATURES = OSD_MASKS[9]
REPLICATED = ("read", "mutation", "snapshot", "checksum", "pgnls")
KINDS = REPLICATED if SELECTION == "20.2.4" else ("ec",)
EMPTY_OTEL = bytes.fromhex("01010100000000")


def off_sdk_proof(config, cache):
    """Inspect official CMake outputs; never define a replacement tracing ABI."""
    raw = config.read_bytes()
    configured = cache.read_bytes()
    if re.search(rb"^\s*#\s*define\s+HAVE_JAEGER(?:\s|$)", raw, re.MULTILINE):
        raise RuntimeError("native v9 oracle requires HAVE_JAEGER undefined")
    if b"/* #undef HAVE_JAEGER */" not in raw or b"WITH_JAEGER:BOOL=OFF\n" not in configured:
        raise RuntimeError("official SDK does not prove WITH_JAEGER=OFF")
    return dict(cmake_option="WITH_JAEGER=OFF", have_jaeger=False,
                generated_config_sha256=hashlib.sha256(raw).hexdigest(),
                cmake_cache_sha256=hashlib.sha256(configured).hexdigest(),
                scope="official OFF SDK; native invalid/empty OTEL only")


def verify_native_fixture(kind, front, data, header, metadata, routing):
    """Cross-check exported native receipts without generating protocol vectors."""
    if kind not in (*REPLICATED, "ec") or len(header)!=HEADER.size:
        raise RuntimeError("outside closed v9 vector set or invalid native header")
    fields=HEADER.unpack(header)
    seq,tid,typ,priority,version,padding,off,ack,flags,compat,reserved=fields
    if (seq,tid,typ,priority,version,padding,off,ack,flags,compat,reserved)!=(1,77,42,127,9,0,0,3,1,3,0):
        raise RuntimeError("native Type42/v9/compat3 frame metadata differs")
    expected=dict(type=typ,version=version,compat=compat,tid=tid,seq=seq,priority=priority,
                  front_len=len(front),middle_len=0,data_len=len(data),data_off=off,
                  flags=flags,ack_seq=ack,reserved=reserved)
    if any(type(value) is not int for value in metadata.values()) or metadata!=expected or len(front)<98 or front[63:87]!=bytes(24) or front[87:94]!=EMPTY_OTEL:
        raise RuntimeError("native envelope lengths or empty legacy/OTEL trace differ")
    numbers=("pool","seed","shard","raw_hash","client_inc","reqid_inc","reqid_tid","features","epoch","locator_hash","flags","snap","snap_seq","mtime_seconds","mtime_nanoseconds")
    if any(type(routing.get(field)) is not int for field in numbers) or any(type(item) is not int for item in routing.get("snaps",[])):
        raise RuntimeError("native routing integers must not be booleans or strings")
    inc=99 if kind=="snapshot" else 1
    hash_value=0x44 if kind=="pgnls" else 0x11223344
    if (routing.get("pool"),routing.get("seed"),routing.get("shard"),routing.get("raw_hash"),
        routing.get("client_inc"),routing.get("reqid_inc"),routing.get("reqid_tid"),routing.get("features"),
        routing.get("epoch"),routing.get("locator_hash"))!=(7,0x44,2 if kind=="ec" else -1,hash_value,inc,inc,77,FEATURES,11,0x44 if kind=="pgnls" else -1):
        raise RuntimeError("native actual PG/raw hash/incarnation/features/locator differ")
    if routing.get("otel_valid") is not False or routing.get("empty_otel_hex")!=EMPTY_OTEL.hex() or routing.get("legacy_trace_zero") is not True or routing.get("finish_decode_performed") is not True or routing.get("second_finish_decode_needed") is not False:
        raise RuntimeError("native fresh partial/final decode or invalid OTEL proof absent")
    if int.from_bytes(front[94:98],"little")!=inc or int.from_bytes(front[-8:],"little")!=FEATURES:
        raise RuntimeError("native client incarnation or negotiated-feature tail differs")
    if routing.get("object_hex")!=("" if kind=="pgnls" else b"v9-codec".hex()) or routing.get("key_hex")!=("" if kind=="pgnls" else b"route-key".hex()) or routing.get("namespace_hex")!=b"tenant".hex():
        raise RuntimeError("native PGNLS empty oid/explicit hash or object locator differs")
    writes=kind in ("mutation","snapshot")
    flags=4|0x4000000|(32 if writes else 16)|(64 if kind=="snapshot" else 0)|(0x400 if kind=="pgnls" else 0)
    if routing["flags"]!=flags or int.from_bytes(front[32:36],"little")!=flags or int.from_bytes(front[24:28],"little")!=hash_value or int.from_bytes(front[28:32],"little")!=11:
        raise RuntimeError("native flag, actual hash or epoch receipt contradicts front")
    if (routing.get("mtime_seconds"),routing.get("mtime_nanoseconds"))!=((1700000000,123456789) if writes else (0,0)):
        raise RuntimeError("native mtime differs")
    if routing.get("snap")!=(1<<64)-2 or routing.get("snap_seq")!=(7 if kind=="snapshot" else 0) or routing.get("snaps")!=([7,5,2] if kind=="snapshot" else []):
        raise RuntimeError("native head or ordered snapshot context differs")


def collect_native_fixtures(output):
    fronts={p.name[:-len(".front.bin")]:p for p in output.glob("*.front.bin")}
    names={"request-v9-native-"+kind for kind in KINDS}
    if set(fronts)!=names:
        raise RuntimeError("native encoder did not emit exactly the closed v9 vectors")
    fixtures={}
    for kind in KINDS:
        name="request-v9-native-"+kind
        front=fronts[name].read_bytes()
        data=(output/(name+".data.bin")).read_bytes()
        header=(output/(name+".header.bin")).read_bytes()
        metadata=json.loads((output/(name+".native-header.json")).read_text())
        routing=json.loads((output/(name+".decoded-routing.json")).read_text())
        verify_native_fixture(kind,front,data,header,metadata,routing)
        fixtures[name]=dict(front_hex=front.hex(),data_hex=data.hex(),header_hex=header.hex(),
                            front_bytes=len(front),data_bytes=len(data),header_bytes=len(header),
                            native_header=metadata,decoded_routing=routing,
                            decoded_operations=json.loads((output/(name+".decoded-ops.json")).read_text()))
    return fixtures


def build(root, wrapper, build_target="osd_request_v9_native_encoder", output_name="encoded-request-v9", status=None):
    built = build_sdk(root, wrapper, build_target, output_name, unique_output=True, check_config=off_sdk_proof, run=command)
    output = built.output
    checkout = root / ("ceph-" + COMMIT)
    command([str(built.binary), str(output)] + (["--ec"] if "ec" in KINDS else []), root, "native-direct-encoding", built.environment)
    fixtures=collect_native_fixtures(output)
    selection=json.loads((output/"native-feature-selection.json").read_text())
    if selection!=dict(canonical_message_encode=True,features=FEATURES,
                       without_server_squid_features=FEATURES & ~(1<<49),
                       without_server_squid_version=8,with_server_squid_version=9,
                       have_jaeger=False,empty_otel_hex=EMPTY_OTEL.hex()):
        raise RuntimeError("native canonical feature-selection control proof differs")
    compiler_version=command([built.compiler,"--version"],root,"native-compiler-version",built.environment)
    commands=json.loads((built.builddir/"compile_commands.json").read_text())
    wrapper_commands=[entry for entry in commands if pathlib.Path(entry["file"]).resolve()==wrapper.resolve()]
    if len(wrapper_commands)!=1:
        raise RuntimeError("native wrapper lacks a single real CMake compiler command")
    result = {**built.receipt(wrapper, __file__),
              "native_payload_encoder_verified": True,
              "native_canonical_message_encode_verified": True,
              "feature_selection_control": selection,
              "sdk_tracing": built.sdk,
              "native_output_directory":str(output),
              "native_header_version": 9,
              "native_compat_version": 3,
              "compiler": built.compiler, "compiler_version":compiler_version,
              "compiler_binary_sha256":hashlib.sha256(pathlib.Path(built.compiler).read_bytes()).hexdigest(),
              "wrapper_compile_command":wrapper_commands[0],
              "tracer_header_sha256":hashlib.sha256((checkout/"src/common/tracer.h").read_bytes()).hexdigest(),
              "mosdop_header_sha256":hashlib.sha256((checkout/"src/messages/MOSDOp.h").read_bytes()).hexdigest(),
              "message_source_sha256":hashlib.sha256((checkout/"src/msg/Message.cc").read_bytes()).hexdigest(),
              "native_message_header_verified": True,
              "native_payload_decoder_verified": True,
              "header_proof_scope": "native Message envelope settings and MessageFrame serialization of an explicit offline header2 projection; not ProtocolV2 live session execution",
              "offline_transport_inputs": {"sequence": 1, "ack_sequence": 3, "priority": "CEPH_MSG_PRIO_DEFAULT", "message_crc_flags": "MSG_CRC_ALL"},
              "status": status or "freshly constructed native MOSDOp v9 (empty OTEL only) messages directly encoded and separately decoded; decoded objects never re-encoded",
              "fixtures": fixtures}
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
