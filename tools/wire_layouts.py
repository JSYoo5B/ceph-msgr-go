"""Wire declarations compared by ceph_diff, independent of C++ builds."""
import json
from pathlib import Path
import re
import subprocess

import native_env

HERE = Path(__file__).resolve().parent
TABLE = HERE / "wire_layouts.json"
# Shared messages are in the client comparison too. Other headers belong
# exclusively to roles, even on a release that ships the same declaration.
CLIENT = set("""
MClientCapRelease MClientCaps MClientLease MClientMetrics MClientQuota
MClientReclaim MClientReclaimReply MClientReconnect MClientReply MClientRequest
MClientRequestForward MClientSession MClientSnap MCommand MCommandReply MConfig
MFSMap MFSMapUser MGetConfig MGetPoolStats MGetPoolStatsReply MMDSMap MMgrCommand
MMgrCommandReply MMgrMap MMonCommand MMonCommandAck MMonGetMap MMonGetOSDMap
MMonGetVersion MMonGetVersionReply MMonMap MMonSubscribe MMonSubscribeAck
MOSDBackoff MOSDMap MOSDOp MOSDOpReply MPing MPoolOp MPoolOpReply MStatfs
MStatfsReply MWatchNotify
""".split())
STRUCTURES = {
    "client": ("include/ceph_features.h", "include/rados.h", "include/ceph_fs.h",
               "mon/MonMap.cc", "mon/MgrMap.h", "mon/MgrMap.cc", "mds/FSMap.cc",
               "mds/FSMap.h", "mds/MDSMap.cc", "mds/CInode.cc", "osd/OSDMap.cc",
               "auth/cephx/CephxProtocol.cc", "auth/cephx/CephxProtocol.h",
               "auth/cephx/CephxServiceHandler.cc", "msg/async/ProtocolV2.cc",
               "msg/async/frames_v2.cc", "msg/async/crypto_onwire.cc", "osdc/Objecter.h",
               "osdc/Objecter.cc", "common/snap_types.cc", "mds/cephfs_features.h"),
    "daemon": ("osd/osd_types.cc", "osd/ECMsgTypes.cc"),
}


def wrappers():
    result = {}
    for path in sorted(HERE.glob("*_native_encoder.cc")):
        for name in re.findall(r'#include "messages/(M\w+)\.h"', path.read_text()):
            result.setdefault(name, []).append(path.stem.removesuffix("_native_encoder"))
    return result


def paths():
    for name in wrappers():
        yield "client" if name in CLIENT else "daemon", f"src/messages/{name}.h"
    for scope, files in STRUCTURES.items():
        for file in files:
            yield scope, "src/" + file


def facts(body):
    if body is None:
        return {}
    text = re.sub(r"/\*.*?\*/|//[^\n]*", "", body.decode(), flags=re.S)
    result = {}
    for key, value in re.findall(r"\b(HEAD_VERSION|COMPAT_VERSION|STRUCT_VERSION|ev|ver)\s*=\s*([^;{}\n]+);", text):
        result.setdefault(key, []).append(" ".join(value.split()))
    for bit, incarnation, name in re.findall(r"\bDEFINE_CEPH_FEATURE\(\s*(\d+),\s*(\d+),\s*(\w+)", text):
        result["feature " + name] = f"{bit}/{incarnation}"
    for name, number in re.findall(r"^\s*#define\s+(CEPHFS_FEATURE_\w+)\s+(\d+)\b", text, re.M):
        result["feature " + name] = number
    owner = "inline"
    versions = {}
    for line in text.splitlines():
        if match := re.match(r"^\s*(?:\w+\s+)*([\w:]+)::encode\w*\s*\(", line):
            if match[1] != "ceph":
                owner = match[1]
                versions = {}
        for var, value in re.findall(r"\b(v|target_v)\s*=\s*(\d+)\s*;", line):
            versions.setdefault(var, set()).add(int(value))
        if match := re.search(r"\bENCODE_START\(\s*(\w+)\s*,\s*(\w+)\s*,", line):
            # Keep feature-selected alternatives as well as the highest version.
            pair = []
            for token in match.groups():
                if token in versions:
                    result[owner + " " + token] = sorted(versions[token])
                    token = str(max(versions[token]))
                pair.append(token)
            result.setdefault(owner + " encode", []).append("/".join(pair))
    return result


def differences(path, before, after, known):
    a, b = facts(before), facts(after)
    for key in sorted(a.keys() | b.keys()):
        if a.get(key) == b.get(key):
            continue
        change = {"path": path, "field": key, "before": a.get(key), "after": b.get(key)}
        issue = next((row["issue"] for row in known if row == dict(change, issue=row["issue"])), None)
        yield dict(change, issue=issue)


def newest():
    output = subprocess.check_output(["git", "ls-remote", "--tags", "--refs",
                                      "https://github.com/ceph/ceph.git", "v*.2.*"], text=True, timeout=90)
    tags = re.findall(r"refs/tags/v(\d+)\.2\.(\d+)$", output, re.M)
    return [f"v{major}.2.{max(int(p) for n, p in tags if int(n) == major)}"
            for major in sorted(pin["number"] for pin in native_env.RELEASES.values())]


def header(body):
    if body is None:
        raise ValueError("missing message header")
    fields = facts(body)
    return "/".join(fields.get(key, ["1"])[-1] for key in ("HEAD_VERSION", "COMPAT_VERSION"))


def check_layouts(read):
    """Check every compared head/compat pair, including retained producers."""
    table = json.loads(TABLE.read_text())
    inputs = wrappers()
    seen = set()
    for group in table["headers"]:
        for name in group["messages"]:
            if name in seen or group["suite"] not in inputs[name]:
                raise ValueError(f"duplicate or unrelated vector for {name}")
            seen.add(name)
            scope = "client" if name in CLIENT else "daemon"
            for family in table["families"][scope]:
                actual = header(read(family, "src/messages/" + name + ".h"))
                if actual != group.get(family, group["default"]):
                    raise ValueError(f"{family} {name} changed to {actual}")
    if seen != set(inputs):
        raise ValueError(f"unmapped headers {seen ^ set(inputs)}")
    for name, row in (table["structures"] | table["opaque"]).items():
        families = table["families"][row["scope"]]
        actual = [structure(name, lambda path: read(family, "src/" + path)) for family in families]
        if actual != row["versions"]:
            raise ValueError(f"{name} changed to {actual}")
    return len(seen)


def structure(name, read):
    """Read the version selected with all supported features enabled."""
    if name in ("MonMap", "MgrMap"):
        body = read("mon/" + name + ".cc") or read("mon/" + name + ".h")
        return max(map(int, re.findall(rb"ENCODE_START\(\s*(\d+),\s*6,", body)))
    if name == "mon_info_t":
        return max(facts(read("mon/MonMap.cc"))["mon_info_t v"])
    if name == "FSMap":
        return int(facts(read("mds/FSMap.h"))["STRUCT_VERSION"][0])
    if name == "MDSMap extension":
        return max(map(int, facts(read("mds/MDSMap.cc"))["ev"]))
    if name == "InodeStat":
        body = read("mds/CInode.cc").split(b"CInode::encode_inodestat(", 1)[1]
        return int(re.search(rb"ENCODE_START\(\s*(\d+),", body)[1])
    if name == "SnapRealmInfoNew":
        body = read("common/snap_types.cc")
    elif name in ("OSDMap", "OSDMap::Incremental", "pg_pool_t"):
        path = "osd/osd_types.cc" if name == "pg_pool_t" else "osd/OSDMap.cc"
        return max(facts(read(path))[name + " v"])
    elif name.startswith("EC"):
        body = read("osd/ECMsgTypes.cc")
        if name == "ECSubReadReply":
            method = body.split(b"ECSubReadReply::encode(", 1)[1]
            return int(re.search(rb"SERVER_TENTACLE\)\s*\?\s*(\d+)", method)[1])
    else:
        body = read("osd/osd_types.cc")
    return int(facts(body)[name + " encode"][-1].split("/")[0])
