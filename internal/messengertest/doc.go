// Package messengertest holds test doubles shared by the tests of package
// messenger and of internal/policy: CephX keys, tickets and authorizers of
// fixed content, and a scripted msgr2.1 peer. It imports neither package,
// so that the in-package tests of messenger can use it. Nothing here is
// evidence of interoperability with a stock Ceph daemon.
package messengertest
