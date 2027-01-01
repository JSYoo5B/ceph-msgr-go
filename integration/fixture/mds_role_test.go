package main

import (
	"os/exec"
	"strings"
	"testing"
)

func TestMDSRoleObjectOmapPagination(t *testing.T) {
	// Run the embedded reader with the binding's iterator and no more flag.
	// A page can end at the OSD's entry or byte limit before the requested count.
	cmd := exec.CommandContext(t.Context(), fixturePython(t), "-I", "-c", `
import base64, bisect, contextlib, io, json, pathlib, subprocess, sys, tempfile, types
from unittest.mock import Mock

driver = compile(sys.stdin.read(), "objects", "exec")
sys.argv = ["objects", "pool:@:object", "objects"]
rados = sys.modules["rados"] = Mock()
rados.ReadOpCtx = contextlib.nullcontext
client = rados.Rados.return_value
ctx = client.open_ioctx.return_value
ctx.stat.return_value = (0, None)
ctx.read.return_value = b""
ctx.get_xattrs.return_value = []

# The reader opens its temporary file again by name for the header. Windows
# refuses that for a NamedTemporaryFile, which the Linux container allows.
@contextlib.contextmanager
def header_file():
    with tempfile.TemporaryDirectory() as directory:
        path = pathlib.Path(directory, "header")
        path.touch()
        yield types.SimpleNamespace(name=str(path))

tempfile.NamedTemporaryFile = header_file
subprocess.run = lambda args, **options: pathlib.Path(args[-1]).write_bytes(b"header")

def page(op, after, prefix, requested):
    start = bisect.bisect_right(keys, after)
    assert prefix == "" and requested > 0
    batch = keys[start:start + min(cap, requested)]
    return iter((key, key.encode()) for key in batch), 0

ctx.get_omap_vals.side_effect = page
for count, cap in ((0, 1024), (1025, 1024), (4096, 1024), (4096, 137), (4097, 1024), (5000, 137)):
    keys = ["k%04d" % n for n in range(count)]
    output = io.StringIO()
    try:
        with contextlib.redirect_stdout(output):
            exec(driver, {})
    except ValueError as exc:
        assert count > 4096 and "omap exceeds 4096 entries" in str(exc)
        assert not output.getvalue()
    else:
        result = json.loads(output.getvalue())
        assert base64.b64decode(result["omap_header"]) == b"header"
        observed = result["omap"]
        assert count <= 4096 and observed == {
            key: base64.b64encode(key.encode()).decode() for key in keys
        }, (count, cap, len(observed))
`)
	cmd.Stdin = strings.NewReader(mdsRoleObjectsPython)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(err, string(output))
	}
}
