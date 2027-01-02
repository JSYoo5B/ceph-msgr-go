"""Exercise fixture admission and inspect class calls without Ceph bindings."""
import ast
import json
import sys

spec = json.load(sys.stdin)
drivers = {key: ast.parse(source) for key, source in spec["drivers"].items()}
token = spec["token"]


def run(nodes, env):
    exec(compile(ast.Module(nodes, []), "driver", "exec"), env)


def calls(node, name):
    return [c for c in ast.walk(node) if isinstance(c, ast.Call)
            and (getattr(c.func, "attr", None) == name or getattr(c.func, "id", None) == name)]


def assigned(node):
    if isinstance(node, ast.Assign):
        return {n.id for n in ast.walk(node.targets[0]) if isinstance(n, ast.Name)}
    return set()


# Count actual invocations, including the class and method passed to execute.
migration = drivers["migration"]
methods = set()
for call in calls(migration, "call"):
    assert ast.literal_eval(call.args[2]) == "rbd"
    methods.add(ast.literal_eval(call.args[3]))
assert methods == {"dir_get_id", "trash_get", "migration_get", "get_features",
                   "get_snapcontext", "image_group_get", "snapshot_get", "group_image_list"}
execute, = calls(migration, "execute")
assert [ast.unparse(a) for a in execute.args[1:3]] == ["cls", "method"]
assert not calls(migration, "write_full")
assert not calls(drivers["journal"], "flush")


def probe(worker, action, path, count, want):
    # Follow the ordered if/elif dispatch, stopping before native effects.
    tree = drivers[worker]
    branch, = [n for t in tree.body if isinstance(t, ast.Try)
               for n in t.body if isinstance(n, ast.If)]
    env = dict(action=action, path="/owned/" + path, extra=["x"] * count,
               prefix="/owned", directory="owned", snap=False)
    while isinstance(branch, ast.If):
        if eval(compile(ast.Expression(branch.test), "probe", "eval"), env):
            assert want, (worker, action, path, count)
            assert calls(ast.Module(branch.body, []), "flock" if action.startswith("flock") else "fcntl_probe")
            return
        branch = branch.orelse[0]
    assert not want and isinstance(branch, ast.Raise), (worker, action, path, count)


for worker in ("cephfs", "completion", "ranks"):
    paths = {"cephfs": ["go-file"], "ranks": ["mig/file-0"],
             "completion": ["split-%03d-" % i + "s"*215 for i in (0, 1, 16, 31)]}[worker]
    for path in paths + ["other", "split-002-" + "s"*215]:
        for action in ("flock-ex-nb", "flock-sh-nb"):
            for count in (0, 1):
                probe(worker, action, path, count, path in paths and not count
                      and (worker != "ranks" or action == "flock-ex-nb"))
        for action in ("fcntl-probe", "fcntl-probe-ranges"):
            for count in (0, 1, 8, 9):
                probe(worker, action, path, count, path == paths[0] and 0 < count <= 8
                      and (worker == "cephfs" or worker == "completion" and action == "fcntl-probe"))


def admitted(worker, action, plan):
    body = drivers[worker].body
    start = next(i for i, n in enumerate(body) if "ACTIONS" in assigned(n))
    end = next(i for i, n in enumerate(body) if "OUT" in assigned(n))
    env = dict(action=action, plan=plan, token=token, request_id="1",
               identity="client.rbd-base-native-" + token)
    try:
        run(body[start:end], env)
    except ValueError:
        return False
    return True


actions = spec["actions"]
for worker, names in actions.items():
    declared, = [ast.literal_eval(n.value) for n in drivers[worker].body if "ACTIONS" in assigned(n)]
    if set(declared) != set(names):
        raise ValueError((worker, "driver actions differ", set(declared) ^ set(names)))

journal = drivers["journal"]
observe, = [n for n in journal.body if isinstance(n, ast.FunctionDef) and n.name == "observe"]


def action_guards(nodes):
    return [set(ast.literal_eval(n.test.comparators[0])) for n in nodes
            if isinstance(n, ast.If) and isinstance(n.test, ast.Compare)
            and isinstance(n.test.ops[0], ast.In) and ast.unparse(n.test.left) == "action"]


inspect, blocklist = action_guards(observe.body)
lock_setup, lock_receipt = action_guards(journal.body)
for i, checks in enumerate(((inspect,), (blocklist,), (lock_setup, lock_receipt))):
    expected = {name for name, flags in spec["journal_flags"].items() if flags[i]}
    if any(actual != expected for actual in checks):
        raise ValueError(("journal action guard differs", expected, checks))

for worker, plan in spec["plans"].items():
    for action in actions[worker]:
        assert admitted(worker, action, plan), (worker, action)
    for action in ("advance-map", "fence", "unknown", "setup-extra", ""):
        assert not admitted(worker, action, plan), (worker, action)
    for key in ("pool", "base_image", "image", "features", "oracle_client", "go_client",
                "journal_order", "parent", "clone", "snapshot", "write_image"):
        if key in plan and not (worker == "write" and key == "features"):
            assert not admitted(worker, "setup", dict(plan, **{key: "foreign"})), (worker, key)

for worker in ("lock", "write"):
    setup, = [n for n in ast.walk(drivers[worker]) if isinstance(n, ast.If)
              and any("planned" in assigned(a) for a in n.body)]
    start = next(i for i, n in enumerate(setup.body) if "planned" in assigned(n))
    plan = spec["plans"][worker]
    listed = [plan["base_image"]] + ["ceph-msgr-" + image + "-" + token for image in ("parent", "clone", "journal")]
    for extra in ([], ["foreign"]):
        try:
            run(setup.body[start:start+2], dict(plan=plan, token=token, listed=listed+extra))
        except ValueError:
            assert extra
        else:
            assert not extra

lock = drivers["lock"]
env = dict(token=token)
run([n for n in lock.body if assigned(n) & {"SET_ID", "WRONG_COOKIE"}], env)
assert env["WRONG_COOKIE"] == spec["cookie"]
assert {k: list(v) for k, v in env["SET_ID"].items()} == spec["ids"]
kill, = calls(lock, "kill")
assert [ast.unparse(a) for a in kill.args] == ["os.getpid()", "signal.SIGKILL"]
assert any(isinstance(n, ast.If) and ast.unparse(n.test) == "action == 'takeover'"
           and isinstance(n.body[-1], ast.Expr) and n.body[-1].value is kill for n in ast.walk(lock))
clone = drivers["clone"]
limits = ["TRACE_LIMIT", "TRACE_WIDTH", "COPYUP_LIMIT"]
run([n for n in clone.body if assigned(n).intersection(limits)], env)
assert [env[k] for k in limits] == spec["limits"]
assert any(isinstance(n, ast.Constant) and n.value == spec["prefix"] for n in ast.walk(clone))
assert any(isinstance(n, ast.keyword) and n.arg == "debug_rbd" and ast.literal_eval(n.value) == "20"
           for n in ast.walk(clone))


def check_journal():
    # Run the actual action branches with a recording image. A broader
    # earlier branch must not silently bypass the owner check or boundary.
    from types import SimpleNamespace
    from unittest.mock import Mock
    import time

    journal = drivers["journal"]
    dispatch, = [n for n in ast.walk(journal) if isinstance(n, ast.If)
                 and ast.unparse(n.test) == "action == 'concurrent'"]
    plan = spec["plans"]["journal"]
    for action, owners in (("force-break", []), ("force-break", ["a", "b"]),
                           ("force-break", ["a"]), ("takeover", [])):
        image = Mock()
        order = []
        out = {}
        env = dict(action=action, ioctx=None, name=plan["image"], plan=plan,
                   out=out, time=time, TRIM=True, text=str,
                   rbd=SimpleNamespace(Image=lambda *_: image, RBD_LOCK_MODE_EXCLUSIVE=1),
                   owners=lambda _: [dict(owner=o) for o in owners],
                   lockers=lambda _: order.append("lockers"),
                   watchers=lambda _: order.append("watchers"),
                   blocklist=lambda: [], trim_wait=lambda *_: order.append("trim"),
                   apply=lambda _, phase, event: order.append((phase, event)))
        try:
            run([dispatch], env)
        except ValueError as exc:
            assert action == "force-break" and len(owners) != 1 and "one lock owner" in str(exc)
            image.lock_break.assert_not_called()
        else:
            if action == "force-break":
                assert len(owners) == 1
                image.lock_break.assert_called_once_with(1, owners[0])
            else:
                assert "boundary" in out
                assert order == ["lockers", "watchers"] + [
                    ("takeover", e) for e in plan["takeover_events"]] + ["trim"]
        image.close.assert_called_once_with()
    concurrent, = [n for n in journal.body if isinstance(n, ast.FunctionDef) and n.name == "concurrent"]
    assert calls(concurrent, "aio_write")
    assert sorted(ast.literal_eval(c.args[0]) for c in calls(concurrent, "wait_proceed")) == [1, 2, 3]
    assert calls(journal, "rjenkins")
    env = {}
    run([n for n in journal.body if "SPLIT_TRIES" in assigned(n)], env)
    assert env["SPLIT_TRIES"] == 16


check_journal()
