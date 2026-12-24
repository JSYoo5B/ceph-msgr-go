package osd

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func BenchmarkReplicationReplyOneShard(b *testing.B) {
	op := OSDRepOp{TID: 42, From: ceph.PGShard{OSD: 1, Shard: 2}}
	replica := ceph.PGShard{OSD: 3, Shard: 1}
	b.ReportAllocs()
	for b.Loop() {
		reply := op.Reply(replica, 0, 12, OSDFlagOnDisk, ceph.EVersion{})
		if reply.TID != op.TID || reply.PG.Shard != op.From.Shard || reply.From != replica {
			b.Fatal("lost replication identity")
		}
	}
}
