package control

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
)

func TestCommandPrefixBeforeAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		core := &client.Core{Ctx: ctx, Calls: make(chan struct{}, 1)}
		c := &Client{core: core, options: Options{MaxFrameSize: 4096}}
		target := client.TargetTell{Core: core, Context: ctx, Limit: 4096}
		core.Calls <- struct{}{}
		for _, budget := range []uint64{1, 0} {
			core.Config.MaxInFlightBytes = budget
			for _, call := range []func(context.Context, ceph.Command) (ceph.Result, error){c.MonCommand, c.MgrCommand, c.MonTell, c.MgrTell, target.Call} {
				for _, raw := range []string{`{"PREFIX":"status"}`, `{"prefix":" ","Prefix":"x"}`, `{"prefix":1}`, `{`} {
					wait, cancel := context.WithTimeout(ctx, time.Second)
					_, err := call(wait, ceph.Command{JSON: []byte(raw)})
					cancel()
					if err == nil || !strings.Contains(err.Error(), "string prefix") {
						t.Errorf("budget %d, command %q: expected prefix refusal, got %v", budget, raw, err)
					}
				}
			}
		}
	})
}
