package messenger

import (
	"net"
	"testing"
	"time"
)

func TestSessionConfigBounds(t *testing.T) {
	for _, c := range []Config{{}, {KeepaliveInterval: -1}, {KeepaliveTimeout: 15 * time.Second}, {WriteTimeout: -1}, {ResumeTimeout: -1}, {MaxUnacked: -1}} {
		a, b := net.Pipe()
		s := New(&Transport{Conn: a}, c)
		if c.WriteTimeout == 0 && c.KeepaliveInterval == 0 && c.KeepaliveTimeout == 0 && c.ResumeTimeout == 0 && c.MaxUnacked == 0 {
			if s.Err() != nil || s.config.WriteTimeout != 10*time.Second {
				t.Fatal("invalid defaults")
			}
			s.Fail(nil)
		} else if s.Err() == nil {
			t.Fatal("invalid config accepted", c)
		}
		s.Wait()
		_ = b.Close()
	}
}
