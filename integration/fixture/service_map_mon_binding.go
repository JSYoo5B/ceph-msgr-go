package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The per-MON ServiceMap read of the lifecycle cell's native observations
// (the service map lifecycle state helpers) and its provenance control.
//
// tools/service_map_mon_binding_oracle.py reads `status` over a librados
// handle that starts from the MonMap of one epoch and sets
// mon_client_target_rank to the named MON's rank in it, so every session it
// opens or reopens goes to that MON. A read is attributed to the MON only when
// the reply's own MonMap epoch is the binding's epoch; a read with another
// epoch is unattributed, and a read that failed is unavailable. Neither
// carries a ServiceMap.

const (
	serviceMapMonBindingOracle = "/out/service_map_mon_binding_oracle.py"
	serviceMapMonBindingRoot   = "/tmp/ceph-msgr-test"
	serviceMapMonBindingOutput = 8 << 20
)

var serviceMapMonName = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,62}$`)

// serviceMapInterval is when one native read started and ended.
type serviceMapInterval struct {
	Started time.Time `json:"started"`
	Ended   time.Time `json:"ended"`
}

func observeInterval(started time.Time) serviceMapInterval {
	return serviceMapInterval{Started: started.UTC(), Ended: time.Now().UTC()}
}

// serviceMapBindingOutput and serviceMapStatusOutput are the oracle's
// records of the binding and of one status read.
type serviceMapBindingOutput struct {
	MonmapEpoch uint32    `json:"monmap_epoch"`
	Rank        *int      `json:"rank"`
	Started     time.Time `json:"started"`
	Ended       time.Time `json:"ended"`
	Error       string    `json:"error"`
}

type serviceMapStatusOutput struct {
	Started time.Time       `json:"started"`
	Ended   time.Time       `json:"ended"`
	Code    *int            `json:"code"`
	Error   string          `json:"error"`
	Status  json.RawMessage `json:"status"`
}

// serviceMapMonBinding is the public record of a binding: the MonMap epoch
// and the MON's rank in it, or why there is none.
type serviceMapMonBinding struct {
	MonmapEpoch uint32              `json:"monmap_epoch,omitempty"`
	Rank        *int                `json:"rank,omitempty"`
	Interval    *serviceMapInterval `json:"interval,omitempty"`
	Error       string              `json:"error,omitempty"`
}

// serviceMapMonRead is the public record of one status read. Source is
// "attributed", "unattributed" or "unavailable" for a bound read, and
// "answered" or "unavailable" for a reference read, which no binding
// attributes. Only an attributed or answered read carries a ServiceMap.
type serviceMapMonRead struct {
	Source           string                      `json:"source"`
	Reason           string                      `json:"reason,omitempty"`
	ServiceMapEpoch  uint32                      `json:"service_map_epoch,omitempty"`
	Holders          []serviceMapLifecycleHolder `json:"holders"`
	ReplyMonmapEpoch uint32                      `json:"reply_monmap_epoch,omitempty"`
	Interval         *serviceMapInterval         `json:"interval,omitempty"`
}

func publicBinding(b serviceMapBindingOutput) serviceMapMonBinding {
	p := serviceMapMonBinding{MonmapEpoch: b.MonmapEpoch, Rank: b.Rank, Error: b.Error}
	if !b.Started.IsZero() {
		p.Interval = &serviceMapInterval{Started: b.Started.UTC(), Ended: b.Ended.UTC()}
	}
	if p.Error == "" && (b.MonmapEpoch == 0 || b.Rank == nil || *b.Rank < 0) {
		p.Error = "oracle reported no binding"
	}
	return p
}

// answeredServiceMapRead projects one status read without attributing it.
func answeredServiceMapRead(q *serviceMapStatusOutput) serviceMapMonRead {
	r := serviceMapMonRead{Source: "unavailable", Holders: []serviceMapLifecycleHolder{}}
	if q == nil {
		r.Reason = "not read"
		return r
	}
	if !q.Started.IsZero() {
		r.Interval = &serviceMapInterval{Started: q.Started.UTC(), Ended: q.Ended.UTC()}
	}
	switch {
	case q.Error != "" && q.Code != nil:
		r.Reason = fmt.Sprintf("code %d: %s", *q.Code, q.Error)
		return r
	case q.Error != "":
		r.Reason = q.Error
		return r
	case q.Code == nil || *q.Code != 0 || len(q.Status) == 0:
		r.Reason = "status without a successful reply"
		return r
	}
	var reply struct {
		MonMap *struct {
			Epoch uint32 `json:"epoch"`
		} `json:"monmap"`
	}
	epoch, holders, err := decodeServiceMapLifecycleStatus(q.Status, nil)
	if err == nil {
		err = json.Unmarshal(q.Status, &reply)
	}
	if err == nil && (reply.MonMap == nil || reply.MonMap.Epoch == 0) {
		err = errors.New("status without a monmap epoch")
	}
	if err != nil {
		r.Reason = err.Error()
		return r
	}
	r.Source, r.ServiceMapEpoch, r.Holders, r.ReplyMonmapEpoch = "answered", epoch, holders, reply.MonMap.Epoch
	return r
}

// attributeServiceMapRead attributes a bound read to its MON only when the
// binding exists and the reply's MonMap is the one the rank was taken from.
func attributeServiceMapRead(binding serviceMapMonBinding, q *serviceMapStatusOutput) serviceMapMonRead {
	r := answeredServiceMapRead(q)
	if binding.Error != "" {
		r = serviceMapMonRead{Source: "unavailable", Reason: "unbound: " + binding.Error, Holders: []serviceMapLifecycleHolder{}, Interval: r.Interval}
		return r
	}
	if r.Source != "answered" {
		return r
	}
	if r.ReplyMonmapEpoch != binding.MonmapEpoch {
		return serviceMapMonRead{Source: "unattributed", Holders: []serviceMapLifecycleHolder{}, ReplyMonmapEpoch: r.ReplyMonmapEpoch, Interval: r.Interval,
			Reason: fmt.Sprintf("reply monmap e%d is not the binding's e%d", r.ReplyMonmapEpoch, binding.MonmapEpoch)}
	}
	r.Source = "attributed"
	return r
}

// serviceMapMonOracle runs one mode of the oracle in the native oracle
// container and returns its standard output.
func (c *fixtureCluster) serviceMapMonOracle(ctx context.Context, timeout time.Duration, input *ceph.NativeInput, args ...string) ([]byte, error) {
	if c.Container == nil {
		return nil, errors.New("no native oracle container")
	}
	command := ceph.NativeCommand{Argv: append([]string{"python3", serviceMapMonBindingOracle}, args...), Timeout: timeout,
		MaxStdout: serviceMapMonBindingOutput, MaxStderr: 16 << 10, Label: "MON-bound ServiceMap read " + args[0]}
	if input != nil {
		command.Input, command.MaxInput = input, 64
	}
	result, err := c.cluster.RunNativeCommand(ctx, c.Container, command)
	if err != nil {
		return nil, err
	}
	if !result.Complete() || result.ExitCode != 0 {
		return nil, fmt.Errorf("exit=%d complete=%t timed_out=%t", result.ExitCode, result.Complete(), result.TimedOut)
	}
	return result.Stdout, nil
}

// serviceMapMonBoundRead reads mon's own ServiceMap over a bound handle.
func (c *fixtureCluster) serviceMapMonBoundRead(ctx context.Context, mon string) (serviceMapMonBinding, serviceMapMonRead) {
	started := time.Now()
	data, err := c.serviceMapMonOracle(ctx, time.Minute, nil, "query", serviceMapMonBindingRoot, mon)
	return decodeServiceMapMonQuery(data, err, observeInterval(started))
}

func decodeServiceMapMonQuery(data []byte, err error, run serviceMapInterval) (serviceMapMonBinding, serviceMapMonRead) {
	var out struct {
		Binding serviceMapBindingOutput `json:"binding"`
		Query   *serviceMapStatusOutput `json:"query"`
	}
	if err == nil {
		err = json.Unmarshal(data, &out)
	}
	if err != nil {
		// The oracle ran over this interval, with no record of its own.
		return serviceMapMonBinding{Error: err.Error(), Interval: &run},
			serviceMapMonRead{Source: "unavailable", Reason: "oracle: " + err.Error(), Holders: []serviceMapLifecycleHolder{}, Interval: &run}
	}
	binding := publicBinding(out.Binding)
	return binding, attributeServiceMapRead(binding, out.Query)
}
