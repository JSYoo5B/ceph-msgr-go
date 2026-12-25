//go:build linux || darwin

package osd

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

// consumerShape is one way a layer above this package uses Request. Each run
// completes units payload units of size bytes on one connection.
type consumerShape struct {
	name        string
	size, units int
	depth       int
	run         func(worker, index int) error
}

// readShape requests units extents of size bytes in one request. Without
// copying it models a consumer that parses or forwards the reply in place.
// Otherwise the payload must end up in storage the worker already owns.
func (l *loadClient) readShape(name string, size, units, depth int, copying bool) consumerShape {
	destinations := make([][]byte, depth)
	if copying {
		for i := range destinations {
			destinations[i] = make([]byte, size*units)
		}
	}
	return consumerShape{name: name, size: size, units: units, depth: depth, run: func(worker, index int) error {
		request := loadRequest(0)
		request.Operations = make([]Operation, units)
		for i := range request.Operations {
			offset := (index*units + i) % (loadObjectSize / size) * size
			request.Operations[i] = Operation{Code: Read, Offset: uint64(offset), Length: uint64(size)}
		}
		reply, err := l.connections[0].Request(l.ctx, request)
		if err != nil {
			return err
		}
		if len(reply.Operations) != units {
			return errors.New("missing read results")
		}
		for i, op := range reply.Operations {
			if len(op.Data) != size {
				return fmt.Errorf("read returned %d bytes", len(op.Data))
			}
			if copying {
				copy(destinations[worker][i*size:], op.Data)
			}
		}
		return nil
	}}
}

// writeShape writes the segments to consecutive extents. With a scratch
// buffer the consumer joins them first, because one operation takes one
// contiguous payload. Without one, each segment is its own operation of the
// same atomic request.
func (l *loadClient) writeShape(name string, segments [][]byte, scratch []byte) consumerShape {
	size := 0
	for _, segment := range segments {
		size += len(segment)
	}
	return consumerShape{name: name, size: size, units: 1, depth: 1, run: func(_, index int) error {
		offset := index % (loadObjectSize / size) * size
		payloads := segments
		if scratch != nil {
			joined := scratch[:0]
			for _, segment := range segments {
				joined = append(joined, segment...)
			}
			payloads = [][]byte{joined}
		}
		request := loadRequest(0)
		request.Operations = make([]Operation, len(payloads))
		for i, payload := range payloads {
			request.Operations[i] = Operation{Code: Write, Offset: uint64(offset), Length: uint64(len(payload)), Data: payload}
			offset += len(payload)
		}
		reply, err := l.connections[0].Request(l.ctx, request)
		if err == nil && len(reply.Operations) != len(request.Operations) {
			err = errors.New("missing write results")
		}
		return err
	}}
}

// BenchmarkConsumerShapes measures what consumers of the owned request API
// pay for the way they hold payloads and issue concurrent requests.
//
// A view reads the reply in place and a copy moves it into reused storage.
// Their difference is the cost of the caller's copy alone, because both
// allocate the reply.
//
// The three bulk writes carry the same bytes. A contiguous write starts from
// one slice. A joined write first gathers 16 segments into reused scratch, so
// joined minus contiguous estimates the caller's join. A vector sends the
// segments as 16 operations of one atomic request. It avoids the join but
// builds, encodes and completes 16 operations, so joined minus vector is the
// net tradeoff between the two existing strategies and not the join cost.
//
// The last number of a name is the count of requests outstanding on the one
// connection, each in its own goroutine. The compound read asks for 16
// extents in one request, so use a multiple of 16 iterations.
//
// Every case runs complete requests over loopback TCP against the synthetic
// peer in another process. An iteration is one payload unit. ns/op includes
// the peer and cpu-ns/op is this process alone. Neither predicts a storage
// daemon or a physical network.
func BenchmarkConsumerShapes(b *testing.B) {
	data := loadPayload()
	var segments [][]byte
	for rest := data; len(rest) > 0; rest = rest[len(data)/loadMaxOperations:] {
		segments = append(segments, rest[:len(data)/loadMaxOperations])
	}
	for _, mode := range []string{"crc", "secure"} {
		b.Run(mode, func(b *testing.B) {
			l := dialLoadPeer(b, mode, 1)
			for _, shape := range []consumerShape{
				l.readShape("read/4096/view", 4096, 1, 1, false),
				l.readShape("read/4096/copy", 4096, 1, 1, true),
				l.readShape("read/65536/view", 64<<10, 1, 1, false),
				l.readShape("read/65536/copy", 64<<10, 1, 1, true),
				l.readShape("read/1048576/view", 1<<20, 1, 1, false),
				l.readShape("read/1048576/copy", 1<<20, 1, 1, true),
				l.writeShape("write/65536/contiguous", segments[:1], nil),
				l.writeShape("write/1048576/contiguous", [][]byte{data}, nil),
				l.writeShape("write/1048576/vector", segments, nil),
				l.writeShape("write/1048576/joined", segments, make([]byte, len(data))),
				l.readShape("read/4096/view", 4096, 1, 32, false),
				l.readShape("read/4096/compound", 4096, loadMaxOperations, 1, false),
			} {
				b.Run(fmt.Sprintf("%s/%d", shape.name, shape.depth), shape.measure)
			}
			if err := l.disconnect(); err != nil {
				b.Fatal(err)
			}
		})
	}
}

func (s consumerShape) measure(b *testing.B) {
	b.ReportAllocs()
	b.SetBytes(int64(s.size))
	requests := (b.N + s.units - 1) / s.units
	failures := make([]error, s.depth)
	var group sync.WaitGroup
	cpu := counters(b).cpu
	b.ResetTimer()
	for worker := range s.depth {
		group.Go(func() {
			for i := worker; i < requests; i += s.depth {
				if failures[worker] = s.run(worker, i); failures[worker] != nil {
					return
				}
			}
		})
	}
	group.Wait()
	b.StopTimer()
	b.ReportMetric((counters(b).cpu-cpu)*1e9/float64(requests*s.units), "cpu-ns/op")
	if err := errors.Join(failures...); err != nil {
		b.Fatal(err)
	}
}
