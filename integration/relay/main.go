package main

import (
	"encoding/binary"
	"encoding/json"
	"flag"
	"io"
	"log"
	"net"
	"net/netip"
	"os"
	"time"
)

func allowed(endpoint string, peers map[string]string) bool {
	target, err := netip.ParseAddrPort(endpoint)
	if err != nil || target.Port() == 0 {
		return false
	}
	for name, peer := range peers {
		address, e := netip.ParseAddrPort(peer)
		if e == nil && address == target {
			return true
		}
		// MGR standbys publish no address, and an owned MDS that respawns
		// after `ceph mds fail` may bind a different port: their container
		// IP identifies the daemon.
		if len(name) >= 4 && (name[:4] == "mgr." || name[:4] == "mds.") {
			ip, e := netip.ParseAddr(peer)
			if e != nil && address.IsValid() {
				ip = address.Addr()
				e = nil
			}
			if e == nil && ip.Unmap() == target.Addr().Unmap() {
				return true
			}
		}
	}
	return false
}
func forward(conn net.Conn, peers map[string]string) {
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return
	}
	var header [2]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return
	}
	size := binary.BigEndian.Uint16(header[:])
	if size == 0 || size > 256 {
		log.Printf("refused endpoint length %d", size)
		return
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(conn, data); err != nil {
		return
	}
	endpoint := string(data)
	if !allowed(endpoint, peers) {
		log.Printf("refused endpoint %.256q", endpoint)
		return
	}
	remote, err := net.DialTimeout("tcp", endpoint, 5*time.Second)
	if err != nil {
		log.Printf("dial %.256q: %.256q", endpoint, err.Error())
		return
	}
	defer func() { _ = remote.Close() }()
	if _, err = conn.Write([]byte{0}); err != nil {
		return
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return
	}
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(remote, conn); done <- struct{}{} }()
	go func() { _, _ = io.Copy(conn, remote); done <- struct{}{} }()
	<-done
	_ = conn.Close()
	_ = remote.Close()
	<-done
}
func main() {
	listen := flag.String("listen", ":30400", "fixture listener (below the Linux ephemeral port range)")
	peersFile := flag.String("peers", "", "native daemon endpoint allowlist")
	ready := flag.String("ready", "", "readiness file")
	flag.Parse()
	data, err := os.ReadFile(*peersFile)
	if err != nil {
		log.Fatal(err)
	}
	var peers map[string]string
	if err = json.Unmarshal(data, &peers); err != nil || len(peers) == 0 {
		log.Fatal("invalid native daemon allowlist")
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	if *ready != "" {
		if err = os.WriteFile(*ready, nil, 0600); err != nil {
			log.Fatal(err)
		}
	}
	for {
		conn, err := listener.Accept()
		if err != nil {
			if transient, ok := err.(interface{ Temporary() bool }); ok && transient.Temporary() {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			log.Fatal(err)
		}
		go forward(conn, peers)
	}
}
