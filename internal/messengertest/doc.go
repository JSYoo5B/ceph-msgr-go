// Package messengertest holds test doubles shared by the tests of package
// messenger and of internal/policy: CephX keys, tickets and authorizers of
// fixed content, the scripted msgr2.1 peers (Peer, FreshMDSPeer) with
// their fixed authentication (FixtureAuth), and the native frame vectors of
// internal/cephx/testdata (NativeFrames). It imports neither package,
// so that the in-package tests of messenger can use it. Nothing here is
// evidence of interoperability with a stock Ceph daemon.
package messengertest
