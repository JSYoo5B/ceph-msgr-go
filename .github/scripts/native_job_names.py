"""Display names for native jobs, with the test first and only telling settings after it.

A name is presentation. The scenario ID stays the identity in plans, results
and artifacts, and every job shows it in its Scenario step and its summary.
"""
import collections
import re

SUBSYSTEMS = {"cephfs": "CephFS", "mds": "MDS", "mgr": "MGR", "mon": "MON", "osd": "OSD", "rbd": "RBD", "rgw": "RGW"}
WORDS = {"Cephfs": "CephFS", "Mds": "MDS", "Mgr": "MGR", "Mon": "MON", "OSDIO": "OSD I/O"}
# Settings most rows share. Omitting them is safe because every other setting is shown.
DEFAULTS = {"osd-store-bluestore", "osd-replicas-1", "osd-profile-legacy-v6"}
TRANSPORT = {"aes", "aes256k", "ip4", "ip6", "crc", "host", "container"}
SETTINGS = {
    "osd-store-memstore": "MemStore", "osd-store-bluestore": "BlueStore",
    "osd-profile-replicated-pg-v8": "PG v8",
    "osd-profile-replicated-pg-reply-v8": "PG v8, reply v8",
    "osd-profile-replicated-pg-request-v9-reply-v8": "PG v8, request v9, reply v8",
    "aes-svc-aes256k": "AES key, AES256k service", "aes256k-svc-aes": "AES256k key, AES service",
    "race-1": "race", "expiry-1": "expiry", "idle-1": "idle", "mapped-1": "mapped address",
    "auth-epoch-1": "auth epoch", "short-tickets-1": "short tickets", "osd-load-1": "load",
    "native-mgr-preparation-1": "native MGR preparation",
}
PATTERNS = (
    (r"osd-replicas-(\d+)", r"\1 OSDs"),
    (r"osd-soak-(\w+)", r"\1 soak"),
    (r"suite-part-(\d+)-of-(\d+)", r"part \1/\2"),
    (r"managers-(\d+)", r"\1 managers"),
    (r"ceph-(\w+)", lambda m: m[1].capitalize()),
    (r"release-([\d.]+)", r"Ceph \1"),
    (r"mode-rejection-(mon|mgr)", lambda m: m[1].upper() + " mode rejection"),
)


def expand(pattern):
    """The alternatives of a selector built from literals, groups and optional groups."""
    def choices(position):
        found, current = [], [""]
        while position < len(pattern) and pattern[position] != ")":
            if pattern[position] == "|":
                found, current = found + current, [""]
                position += 1
            elif pattern[position] == "(":
                inner, position = choices(position + 1)
                position += 1
                if pattern[position:position + 1] == "?":
                    inner, position = [""] + inner, position + 1
                current = [head + tail for head in current for tail in inner]
            else:
                current = [head + pattern[position] for head in current]
                position += 1
        return found + current, position
    return choices(0)[0]


def phrase(test):
    """Split a Go test name into words, keeping acronyms."""
    test = re.sub(r"^Test(Ceph)?|Integration$", "", test).replace("CephFS", "Cephfs")
    words = re.findall(r"K\d+M\d+|V\d+|OSDIO|[A-Z]+s(?![a-z])|[A-Z]+(?=[A-Z][a-z])|[A-Z]?[a-z]+|[A-Z]+|\d+", test)
    if words[:2] == ["MDS", "Cephfs"]:
        words = words[1:]
    return " ".join(WORDS.get(word) or (word.lower() if re.search(r"^[A-Z][a-z]+$|\d", word) else word)
                    for word in words)


def title(group):
    if group == "mon-mgr":
        return "MON\u2013MGR"
    if group == "mds-cephfs" or group.startswith("mds-cephfs-"):
        group = group.removeprefix("mds-")
    return " ".join(SUBSYSTEMS.get(word, word) for word in group.split("-"))


def purpose(group, test, selector):
    """Name the selected test. A suite shows its first test and how many follow."""
    name = title(group)
    if not selector or not re.fullmatch(r"\^[\w()|?]+\$", selector):
        return " ".join([name, test]).strip()
    first, *others = [phrase(item) for item in expand(selector[1:-1])]
    known = set(first.lower().split())
    if not known & ({word.lower() for word in SUBSYSTEMS} | {name.split()[0].lower()}):
        first = (name.split()[0] + " " + first).strip()
    return first + (" +%d test%s" % (len(others), "s"[:len(others) > 1]) if others else "")


def transport(parts):
    """Show the whole connection once any part of it differs from secure IPv4 in a container."""
    words = []
    if {"crc", "ip6", "host"} & parts:
        words = ["CRC" if "crc" in parts else "secure", "IPv6" if "ip6" in parts else "IPv4"]
        words += [word for word in ("host", "container") if word in parts]
    # Rows normally pair CRC with AES and secure mode with AES256k.
    if ("aes" in parts) != ("crc" in parts) and {"aes", "aes256k"} & parts:
        words.insert(0, "AES" if "aes" in parts else "AES256k")
    return " ".join(words)


def setting(part):
    if part in SETTINGS:
        return SETTINGS[part]
    for pattern, replacement in PATTERNS:
        if re.fullmatch(pattern, part):
            return re.sub(pattern, replacement, part)
    return part.replace("-", " ")


def describe(job):
    """Return the test one planned job runs and its settings, in order."""
    scenario = job["scenario"]
    details = []
    if match := re.match(r"discovery\.(\d+\.\d+\.\d+)\.", scenario):
        details.append("Ceph " + match[1])
        scenario = scenario[match.end():]
    profile, _, test = scenario.partition(".t-")
    # A dotted patch version belongs to one setting.
    parts = re.split(r"\.(?!\d)", profile)
    group, parts = parts[0], parts[1:]
    first = [part for part in parts if part.startswith(("ceph-", "release-"))]
    details += map(setting, first)
    if job.get("arch", "amd64") != "amd64":
        details.append(job["arch"].upper())
    details.append(transport(set(parts)))
    details += [setting(part) for part in parts if part not in TRANSPORT and part not in first and (
        part not in DEFAULTS or part == "osd-store-bluestore" and group.startswith("osd"))]
    return purpose(group, test, job.get("test_run")), [item for item in details if item]


def area(job):
    """Group a job by the part of Ceph its test covers."""
    group = re.split(r"[-.]", job["scenario"])[0]
    return {"osd": "OSD", "rbd": "RBD", "rgw": "RGW", "mds": "CephFS", "cephfs": "CephFS"}.get(group, "MON and MGR")


def batch_names(jobs, title=None):
    """Name the jobs of one batch in order: the test, then what sets it apart.

    Only jobs of the same test need settings, and only those that differ.
    title is the name of the calling job, which the test need not repeat.
    """
    described = [describe(job) for job in jobs]
    siblings = collections.defaultdict(list)
    for test, details in described:
        siblings[test].append(details)
    names = []
    for job, (test, details) in zip(jobs, described):
        shared = set.intersection(*map(set, siblings[test]))
        details = [item for item in details if item not in shared]
        name = test
        for group in (title, title.replace(" and ", "\u2013")) if title else ():
            if (test + " ").startswith(group + " "):
                name = test[len(group):].lstrip()
        # Rows without a selector run the fixture's own suite.
        if not name or name[0] == "+":
            name = ("Default suite " + name).strip()
        name = name[0].upper() + name[1:]
        if rows := job.get("sequence_rows"):
            details = details + [rows + " rows"]
        names.append(name + (" (%s)" % ", ".join(details) if details else ""))
    count = collections.Counter(names)
    return [name if count[name] == 1 else name + " " + job["scenario"] for name, job in zip(names, jobs)]


def call_name(batch):
    """The name of the job that calls native-scenarios.yml for a batch."""
    return batch.get("title") or ("Tests %d" % (batch["batch"] + 1) if batch["batch"] else "Tests")
