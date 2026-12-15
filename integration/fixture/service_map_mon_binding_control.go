package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The control service-map-mon-binding checks the binding against the hazard
// it removes: a bound handle and a reference handle given only the MON's
// addresses (the former `ceph -m <addresses> status`) both learn the map and
// read `status`; the control then stops that MON, which must not be the
// leader, and both read again. The MON is left stopped; the requesting test
// starts it and waits for the full quorum. A stopped MON answers nothing, so
// an answer to the bound handle after the stop would be another MON's map
// recorded as this MON's, and the reference handle's answer shows that the
// former read does exactly that.

const serviceMapMonBindingReceipt = "service-map-mon-binding.json"

var serviceMapBindingToken = regexp.MustCompile(`^[0-9a-f]{32}$`)

// serviceMapMonBindingReads are one round of the control's two reads.
type serviceMapMonBindingReads struct {
	Bound     serviceMapMonRead `json:"bound"`
	Reference serviceMapMonRead `json:"reference"`
}

// serviceMapMonBindingReceiptV1 is the control's public receipt.
type serviceMapMonBindingReceiptV1 struct {
	Token     string                     `json:"token"`
	Mon       string                     `json:"mon"`
	Leader    string                     `json:"leader"`
	Quorum    []string                   `json:"quorum"`
	Binding   serviceMapMonBinding       `json:"binding"`
	Before    *serviceMapMonBindingReads `json:"before,omitempty"`
	Ready     *time.Time                 `json:"ready,omitempty"`
	Stop      *serviceMapInterval        `json:"stop,omitempty"`
	StopError string                     `json:"stop_error,omitempty"`
	Resumed   *time.Time                 `json:"resumed,omitempty"`
	After     *serviceMapMonBindingReads `json:"after,omitempty"`
	Error     string                     `json:"error,omitempty"`
}

func decodeServiceMapMonInterrupt(r *serviceMapMonBindingReceiptV1, data []byte, err error) {
	var out struct {
		Binding serviceMapBindingOutput            `json:"binding"`
		Before  map[string]*serviceMapStatusOutput `json:"before"`
		After   map[string]*serviceMapStatusOutput `json:"after"`
		Ready   *time.Time                         `json:"ready"`
		Resumed *time.Time                         `json:"resumed"`
		Error   string                             `json:"error"`
	}
	if err == nil {
		err = json.Unmarshal(data, &out)
	}
	if err != nil {
		r.Error = "oracle: " + err.Error()
		return
	}
	r.Binding = publicBinding(out.Binding)
	round := func(reads map[string]*serviceMapStatusOutput) *serviceMapMonBindingReads {
		if reads == nil {
			return nil
		}
		return &serviceMapMonBindingReads{Bound: attributeServiceMapRead(r.Binding, reads["bound"]), Reference: answeredServiceMapRead(reads["reference"])}
	}
	r.Before, r.After, r.Ready, r.Resumed = round(out.Before), round(out.After), out.Ready, out.Resumed
	if out.Error != "" {
		r.Error = "oracle: " + out.Error
	}
}

// serviceMapMonBindingControl answers "<id> <token> <mon>". A request it
// cannot run is still answered, with the receipt's error; only a malformed
// request fails the control.
func (c *fixtureCluster) serviceMapMonBindingControl(ctx context.Context, out string, fields []string) error {
	if len(fields) != 3 || !serviceMapBindingToken.MatchString(fields[1]) || !serviceMapMonName.MatchString(fields[2]) {
		return errors.New("invalid MON binding control request")
	}
	r := serviceMapMonBindingReceiptV1{Token: fields[1], Mon: fields[2], Quorum: []string{}}
	c.serviceMapMonBindingRun(ctx, out, &r)
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, serviceMapMonBindingReceipt+".tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, serviceMapMonBindingReceipt))
}

func (c *fixtureCluster) serviceMapMonBindingRun(ctx context.Context, out string, r *serviceMapMonBindingReceiptV1) {
	quorum := c.serviceMapLifecycleQuorum(ctx)
	r.Leader, r.Quorum = quorum.Leader, quorum.Quorum
	switch {
	case quorum.Error != "":
		r.Error = "quorum unread: " + quorum.Error
		return
	case !slices.Contains(r.Quorum, r.Mon) || r.Mon == r.Leader:
		// Stopping the leader would also stop every answer until an election.
		r.Error = "the MON is not a peon in the quorum"
		return
	}
	if _, err := c.daemon(ctx, "mon", r.Mon); err != nil {
		r.Error = err.Error()
		return
	}
	marker := filepath.Join(out, "service-map-mon-binding."+r.Token+".ready")
	defer func(name string) { _ = os.Remove(name) }(marker)
	input := ceph.NewNativeInput()
	defer func() { _ = input.Close() }()
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data, err := c.serviceMapMonOracle(ctx, 4*time.Minute, input, "interrupt", serviceMapMonBindingRoot, "/out", r.Token, r.Mon)
		done <- result{data, err}
	}()
	ready := time.NewTimer(2 * time.Minute)
	defer ready.Stop()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		select {
		case <-tick.C:
			continue
		case res := <-done:
			decodeServiceMapMonInterrupt(r, res.data, res.err)
			if r.Error == "" {
				r.Error = "the oracle ended before its readiness"
			}
			return
		case <-ready.C:
			r.Error = "the oracle reported no readiness within 2 minutes"
		case <-ctx.Done():
			r.Error = ctx.Err().Error()
		}
		_ = input.Close()
		res := <-done
		decodeServiceMapMonInterrupt(r, res.data, res.err)
		return
	}
	started := time.Now()
	err := c.runDaemonAction(ctx, out, "mon", "stop", r.Mon)
	stop := observeInterval(started)
	r.Stop = &stop
	if err != nil {
		// Without a stop the second reads would show nothing: end the oracle.
		r.StopError = err.Error()
		_ = input.Close()
	} else if err = input.Write(ctx, []byte("resume\n")); err != nil {
		r.StopError = "resume not delivered: " + err.Error()
	}
	_ = input.Close()
	res := <-done
	decodeServiceMapMonInterrupt(r, res.data, res.err)
}

var _ = defineRequestControl("service-map-mon-binding", controlAfterRanked, (*fixtureCluster).serviceMapMonBindingControl)

var _ = collectDiagnosticFiles("service-map-mon-binding.json")
