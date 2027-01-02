package integration_test

import (
	"encoding/json"
	"errors"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

func TestErasureAcceptedVectorJudgement(t *testing.T) {
	ops := []ecOp{ecWriteFull([]byte("x")), ecOmapSet("k", []byte("v"))}
	good := func() osd.Reply {
		return osd.Reply{Transaction: 7, Submission: osd.Submission{Transaction: 7}, Flags: cephosd.FlagOnDisk, Operations: []osd.OperationResult{{Code: osd.WriteFull}, {Code: osd.SetOmapValues}}}
	}
	if err := judgeAcceptedVector(ops, good(), nil); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*osd.Reply){
		"aggregate":      func(r *osd.Reply) { r.Code = -95 },
		"not committed":  func(r *osd.Reply) { r.Flags = 0 },
		"submission":     func(r *osd.Reply) { r.Submission.Transaction = 6 },
		"missing op":     func(r *osd.Reply) { r.Operations = r.Operations[:1] },
		"per-op result":  func(r *osd.Reply) { r.Operations[1].Result = -95 },
		"another opcode": func(r *osd.Reply) { r.Operations[1].Code = osd.ClearOmap },
		"output":         func(r *osd.Reply) { r.Operations[0].Data = []byte("x") },
	} {
		r := good()
		edit(&r)
		if judgeAcceptedVector(ops, r, nil) == nil {
			t.Error("accepted:", name)
		}
	}
	if judgeAcceptedVector(ops, good(), errors.New("lost")) == nil {
		t.Error("accepted a failed request")
	}
}

func TestErasureHeadJudgement(t *testing.T) {
	var state omapWriteState
	raw := `{"code":0,"data":"eA==","attributes":[{"name":"YQ==","value":"YjE="}],"header":"aGRy",
		"omap":{"operations":[{"result":0,"more":false,"entries":[{"key":"aw==","value":"dg=="}]},{"result":0,"entries":[]}]}}`
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		t.Fatal(err)
	}
	good := func() ecHead {
		return ecHead{data: []byte("x"), attrs: map[string][]byte{"a": []byte("b1")}, omap: map[string][]byte{"k": []byte("v")}, header: []byte("hdr")}
	}
	if err := judgeECHead(t, state, good()); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*ecHead){
		"bytes":         func(h *ecHead) { h.data = []byte("y") },
		"xattr":         func(h *ecHead) { h.attrs["a"] = nil },
		"OMAP value":    func(h *ecHead) { h.omap["k"] = []byte("w") },
		"missing entry": func(h *ecHead) { h.omap["l"] = nil },
		"extra entry":   func(h *ecHead) { h.omap = nil },
		"header":        func(h *ecHead) { h.header = nil },
	} {
		want := good()
		edit(&want)
		if judgeECHead(t, state, want) == nil {
			t.Error("accepted another", name)
		}
	}
	state.Code = -2
	if judgeECHead(t, state, good()) == nil {
		t.Error("accepted an absent object")
	}
}
