package integration_test

import (
	"context"
	"testing"
)

type serviceWatchRequest struct {
	Service       string            `json:"service"`
	Daemon        string            `json:"daemon"`
	Expect        string            `json:"expect"`
	WaitSeconds   int               `json:"wait_seconds"`
	StableSeconds int               `json:"stable_seconds,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
	Status        map[string]string `json:"status,omitempty"`
	TaskStatus    map[string]string `json:"task_status,omitempty"`
}

func serviceWatchInput(service, daemon, expect string, metadata, status, task map[string]string) serviceWatchRequest {
	return serviceWatchRequest{Service: service, Daemon: daemon, Expect: expect, WaitSeconds: 60, Metadata: metadata, Status: status, TaskStatus: task}
}

// serviceWatch asks the native oracle (public librados MON and MGR commands,
// not the Go client) to wait until the named daemon matches, or is absent.
func serviceWatch(t *testing.T, ctx context.Context, service, daemon, expect string, metadata, status, task map[string]string) poolReceipt {
	t.Helper()
	return nativePool(t, ctx, "servicewatch", serviceWatchInput(service, daemon, expect, metadata, status, task))
}
