package mds

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// Synthetic MDS peers; not native evidence. The live acceptance of the
// opt-in is TestCephMDSCephFSCharmapIntegration (namespace, alternate names,
// restart) and a leaf of TestCephMDSSessionsIntegration (a filesystem that
// requires CHARMAP).

// TestCephFSCharmapOptInRequiresCephFS refuses the opt-in without the CephFS
// profile: the bit would claim entry creation on a session that cannot send
// metadata requests.
func TestCephFSCharmapOptInRequiresCephFS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := controltest.Options(t, 20, [16]byte{1})
	options.EnableMDS, options.EnableCephFSCharmap = true, true
	if c, err := control.Dial(ctx, options); err == nil || err.Error() != "ceph: EnableCephFSCharmap requires EnableCephFS" {
		if c != nil {
			_ = c.Close()
		}
		t.Fatal("charmap opt-in admitted without EnableCephFS", err)
	}
}

// TestCephFSCharmapOptInDeclaresOnlyCharmap requires the opt-in to add
// exactly bit 22 to the CephFS declaration, in the accessor and in
// REQUEST_OPEN, and the library to send a request's name and alternate name
// unchanged: it applies no charmap of its own.
func TestCephFSCharmapOptInDeclaresOnlyCharmap(t *testing.T) {
	want := CephFSClientFeatures()
	want[ceph.CephFSFeatureCharmap/8] |= 1 << (ceph.CephFSFeatureCharmap % 8)
	if !bytes.Equal(CephFSCharmapClientFeatures(), want) || FeatureBitsetHas(CephFSClientFeatures(), ceph.CephFSFeatureCharmap) {
		t.Fatal("the opt-in bitset is not the CephFS bitset plus CHARMAP", CephFSCharmapClientFeatures())
	}
	c, peers, ctx := cephfsTestClientOptions(t, func(*mdsTestPeer, int) {}, func(o *control.Options) { o.EnableCephFSCharmap = true })
	got := ClientFeatures(c)
	if !bytes.Equal(got, mdsproto.CephFSCharmapClientFeatures) {
		t.Fatal("opt-in client reports another declaration", got)
	}
	got[2] = 0
	if !bytes.Equal(ClientFeatures(c), mdsproto.CephFSCharmapClientFeatures) || !bytes.Equal(mdsproto.CephFSCharmapClientFeatures, want) {
		t.Fatal("the reported declaration aliases the client's own")
	}
	m, err := Open(ctx, c, Target{FilesystemID: 7, Rank: 0, Address: "v2:192.0.2.1:6805/17"})
	if err != nil {
		t.Fatal(err)
	}
	peer := mdsNextPeer(t, ctx, peers)
	pending := mdsStartSession(m, ctx, SessionOptions{RenewInterval: time.Hour})
	open, err := mdsproto.DecodeClientSession(peer.next(t), 0)
	if err != nil || open.Op != cephmds.SessionRequestOpen || !bytes.Equal(open.SupportedFeatures, want) {
		t.Fatal("REQUEST_OPEN does not declare the opt-in bitset", open.SupportedFeatures, err)
	}
	peer.send(t, mdsSessionV7(cephmds.SessionOpen, 0, nil, 0, false))
	result := awaitSessionOpen(t, ctx, pending)
	if result.err != nil {
		t.Fatal(result.err)
	}
	s := result.session
	mdsSessionNext(t, peer, cephmds.SessionRequestRenewCaps)
	// A name the stock client would fold and normalize, with its original
	// spelling as the alternate name; and one it would not have produced.
	for _, r := range []Request{
		{Op: cephmds.OpMkdir, Path: cephmds.FilePath{Ino: 0x10000000001, Path: "caf\u00e9-dir"}, AlternateName: []byte("Cafe\u0301-Dir")},
		{Op: cephmds.OpCreate, Path: cephmds.FilePath{Ino: 0x10000000001, Path: "Upper\xff"}},
	} {
		call, err := s.Submit(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		sent, err := mdsproto.DecodeClientRequest(peer.next(t), 0)
		if err != nil || sent.Op != r.Op || sent.Path.Path != r.Path.Path || !bytes.Equal(sent.AlternateName, r.AlternateName) {
			t.Fatalf("the library changed the caller's name or alternate name: %q %q %v", sent.Path.Path, sent.AlternateName, err)
		}
		peer.send(t, cephfsReply(r.Op, call.Transaction(), 0, true, nil))
		if _, err := call.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
