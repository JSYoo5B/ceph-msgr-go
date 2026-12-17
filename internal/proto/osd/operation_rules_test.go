package osd

import (
	"errors"
	"testing"
)

func TestOperationVariantOwnership(t *testing.T) {
	variants := map[variant]func(*Operation){
		fieldOmap:         func(o *Operation) { o.Omap.MaxEntries = 1 },
		fieldXattr:        func(o *Operation) { o.Xattr.Name = "x" },
		fieldClass:        func(o *Operation) { o.Class.Class = "x" },
		fieldAllocHint:    func(o *Operation) { o.AllocHint.Flags = 1 },
		fieldChecksum:     func(o *Operation) { o.Checksum.Seed = 1 },
		fieldWatch:        func(o *Operation) { o.Watch.Cookie = 1 },
		fieldSparseRead:   func(o *Operation) { o.SparseRead.MaxOutputBytes = 1 },
		fieldMapExt:       func(o *Operation) { o.MapExt.MaxOutputBytes = 1 },
		fieldListWatchers: func(o *Operation) { o.ListWatchers.MaxOutputBytes = 1 },
		fieldListSnaps:    func(o *Operation) { o.ListSnaps.MaxOutputBytes = 1 },
		fieldCopyFrom:     func(o *Operation) { o.CopyFrom.Version = 1 },
		fieldSetChunk:     func(o *Operation) { o.SetChunk.SourceLength = 1 },
		fieldVersion:      func(o *Operation) { o.Version = 1 },
		fieldSnap:         func(o *Operation) { o.Snap = 1 },
	}
	for code, rule := range operationRules {
		for field, set := range variants {
			op := Operation{Code: code}
			set(&op)
			if op.fields() != field {
				t.Fatalf("field %#x missing", field)
			}
			if field == rule.owns {
				continue
			}
			if _, _, err := ValidateOperations([]Operation{op}, 4096); !errors.Is(err, ErrRequest) {
				t.Errorf("code %#x field %#x: %v", code, field, err)
			}
		}
	}
}
