package policy

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

func BenchmarkBind1Ticket(b *testing.B) {
	b.ReportAllocs()
	ticket := cephx.PeerTicket{EntityType: ceph.EntityTypeClient, EntityID: "reader", GlobalID: 42, Caps: "allow r"}
	for b.Loop() {
		auth := TicketAuth(ticket)
		if auth.GlobalID != ticket.GlobalID || PeerTicket(auth) != ticket {
			b.Fatal("ticket round trip")
		}
	}
}
