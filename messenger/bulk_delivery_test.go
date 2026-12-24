package messenger

import (
	"bytes"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestConcurrentBulkDelivery(t *testing.T) {
	s, r, _ := testSession(t)
	s.Start()
	done := make(chan error, 4)
	for i := range 4 {
		go func() {
			data := bytes.Repeat([]byte{byte(i + 1)}, 256<<10)
			err := s.Deliver(t.Context(), message.Message{Type: ceph.MonCommandMessage, Front: []byte{byte(i + 1)}, Data: data})
			if err == nil {
				clear(data)
			}
			done <- err
		}()
	}
	seen := map[byte]bool{}
	for range 4 {
		m := readRequest(t, r)
		if len(m.Front) != 1 || seen[m.Front[0]] || !bytes.Equal(m.Data, bytes.Repeat(m.Front, 256<<10)) {
			t.Fatal("interleaved or reused data")
		}
		seen[m.Front[0]] = true
	}
	for range 4 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
