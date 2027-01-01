package control

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func TestConfigCancelBeforePublish(t *testing.T) {
	c, ctx, _ := subscriptionFixture(t)
	stream, err := c.WatchConfig(ctx, ConfigOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	got := clienttest.CancelBeforePublish(t, &c.core.Mu, stream.Next, func() { stream.pending = map[string]string{"key": "value"} })
	if got["key"] != "value" {
		t.Fatal(got)
	}
}
