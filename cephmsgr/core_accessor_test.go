package cephmsgr

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
)

// Packages of this module reach the core of a Client only through the
// accessor that this package installs at initialization.
func TestClientCoreAccessorReturnsTheClientCore(t *testing.T) {
	c := &Client{core: &client.Core{}}
	if client.Of(c) != c.core {
		t.Fatal("accessor returned another core")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("accessor answered for an owner type it was not installed for")
		}
	}()
	client.Of(&Options{})
}
