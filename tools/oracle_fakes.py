"""Shared test doubles for the owned-pool oracles."""
import json
import pathlib


class FakeLib:
    def __init__(self):
        self.destroyed = []

    def rados_ioctx_destroy(self, io):
        self.destroyed.append(io)


class FakeRados:
    @staticmethod
    def check(code):
        if code < 0:
            raise RuntimeError("native failure %d" % code)

    def __init__(self):
        self.native = self
        self.lib, self.opened, self.root = FakeLib(), [], pathlib.Path("/control")

    def ioctx(self, cluster, pool, namespace=""):
        self.opened.append((cluster, pool, namespace))
        return "io-%d" % len(self.opened)


class FakeOSD:
    """One OSD's runtime options behind config get and config set."""

    def __init__(self, values, refuse=None, ignore=None, get_reply=None):
        self.values = values
        self.refuse, self.ignore, self.get_reply = refuse, ignore, get_reply
        self.commands = []

    def osd(self, cluster, osd, command, limit):
        self.commands.append((osd, command))
        option = command["var"]
        if command["prefix"] == "config get":
            if self.get_reply is not None:
                return self.get_reply
            return 0, json.dumps({option: str(self.values[option])}).encode(), "", None
        if option == self.refuse:
            return -22, b"", "refused", None
        if option != self.ignore:
            self.values[option] = int(command["val"][0])
        return 0, b'{"success":""}', "", None


class ConfigRados:
    """The central configuration as `config set`, `config rm` and `config
    dump` change and read it, and OSDs whose effective values follow it after
    `lag` reads each; no daemon is involved."""

    defaults = {}
    first_option = None
    refusal = -22

    def __init__(self, entries=(), osds=(0, 1, 2, 3), lag=0, refuse=(), down=()):
        self.entries, self.refuse, self.commands, self.last_status = dict(entries), set(refuse), [], ""
        self.osds, self.down, self.lag = list(osds), set(down), lag
        self.reads = {osd: 0 for osd in osds}
        self.applied = {osd: self.central() for osd in osds}

    def central(self):
        values = dict(self.defaults)
        for (section, name), value in self.entries.items():
            if section == "osd" and name in values:
                values[name] = int(value)
        return values

    def record(self, command):
        return command["prefix"]

    def mon(self, cluster, command):
        self.commands.append(self.record(command))
        if command["prefix"] in self.refuse:
            return self.refusal, b""
        key = (command.get("who"), command.get("name"))
        if command["prefix"] == "config set":
            self.entries[key] = command["value"]
            self.reads = {osd: 0 for osd in self.osds}
        elif command["prefix"] == "config rm":
            self.entries.pop(key, None)
            self.reads = {osd: 0 for osd in self.osds}
        elif command["prefix"] == "config dump":
            return 0, json.dumps([{"section": s, "name": n, "value": v} for (s, n), v in self.entries.items()]).encode()
        return 0, b""

    def dump(self, cluster):
        return {"osds": [{"osd": osd, "up": 0 if osd in self.down else 1, "in": 1} for osd in self.osds]}

    def osd(self, cluster, osd, command, limit):
        assert command["prefix"] == "config get", command
        name = command["var"]
        if name == self.first_option:
            # One read of every option counts as one read of the OSD.
            self.reads[osd] += 1
            if self.reads[osd] > self.lag:
                self.applied[osd] = self.central()
        return 0, json.dumps({name: str(self.applied[osd][name])}).encode(), "", None


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds
