package integration_test

import (
	"encoding/json"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

// The pool check accepts only the erasure-coded width without the overwrite
// and optimization flags, and the sequence keeps its refused and applied
// steps apart at both stripe widths.
func TestErasureAlignedAppendSequenceAndPoolCheck(t *testing.T) {
	pool := func(edit func(map[string]any)) []byte {
		p := map[string]any{"pool": 5, "type": 3, "size": 4, "min_size": 3, "erasure_code_profile": erasureK2M2.profile, "flags_names": "hashpspool", "stripe_width": 8192}
		edit(p)
		raw, err := json.Marshal(map[string]any{"pools": []any{p}})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if stripe, err := stripeWithoutOverwrites(pool(func(map[string]any) {}), 5, erasureK2M2); err != nil || stripe != 8192 {
		t.Fatal("the pool without overwrites was refused", stripe, err)
	}
	for name, edit := range map[string]func(map[string]any){
		"overwrites":      func(p map[string]any) { p["flags_names"] = "hashpspool,ec_overwrites" },
		"optimizations":   func(p map[string]any) { p["flags_names"] = "hashpspool,ec_optimizations" },
		"replicated":      func(p map[string]any) { p["type"] = 1 },
		"another width":   func(p map[string]any) { p["size"] = 3 },
		"another profile": func(p map[string]any) { p["erasure_code_profile"] = erasureK2M1.profile },
		"no stripe":       func(p map[string]any) { p["stripe_width"] = 0 },
		"odd stripe":      func(p map[string]any) { p["stripe_width"] = 4097 },
		"another pool":    func(p map[string]any) { p["pool"] = 6 },
	} {
		if _, err := stripeWithoutOverwrites(pool(edit), 5, erasureK2M2); err == nil {
			t.Fatal("a pool that is not the width without overwrites was accepted:", name)
		}
	}
	// A model of pinned do_osd_ops for the operations of the sequence must
	// agree with every step's declared outcome.
	for _, stripe := range []uint64{8192, 16384} {
		size, exists := uint64(0), false
		for _, step := range alignedAppendSteps(stripe) {
			next, present, failing := size, exists, -1
			for i, op := range step.ops {
				offset, length := op.op.Offset, uint64(len(op.op.Data))
				refused := false
				switch op.op.Code {
				case osd.Append:
					offset = next
					fallthrough
				case osd.Write:
					refused = offset%stripe != 0 || !present && offset != 0 || present && offset != next
					if !refused {
						next, present = offset+length, true
					}
				case osd.Zero:
					// At or past the end of an existing object: a no-op.
					refused = !present || length != 0 || op.op.Length < 1 || offset < next
					if op.echo != 0 != (present && op.op.Length >= 1 && offset < next && offset+op.op.Length >= next) {
						t.Fatal("the step's echoed opcode disagrees with the ZERO to TRUNCATE rewrite", step.name)
					}
				case osd.Truncate:
					refused = true
				case osd.WriteFull:
					next, present = length, true
				case osd.Delete:
					next, present = 0, false
				case osd.SetXattr:
					present = true
				default:
					t.Fatal("the sequence holds an operation the model does not know", step.name)
				}
				if refused {
					failing = i
					break
				}
			}
			changes := step.applied && !step.noop
			if (step.applied || step.noop) != (failing < 0) || failing >= 0 && failing != step.failing || step.noop != (failing < 0 && next == size && present == exists && step.ops[0].op.Code == osd.Zero) || step.applied && step.noop {
				t.Fatalf("stripe %d, step %q: the model refuses at %d, the step declares applied=%v failing=%d", stripe, step.name, failing, step.applied, step.failing)
			}
			if changes {
				size, exists = next, present
			}
		}
		if exists {
			t.Fatal("the sequence does not end with the object deleted")
		}
	}
}
