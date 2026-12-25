package osd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

const (
	loadObjectSize = 4 << 20
	loadCompound   = 2 * 4096
	// loadMaxOperations bounds the vectors the synthetic peer answers.
	loadMaxOperations = 16
)

func loadPayload() []byte {
	data := make([]byte, 1<<20)
	source := rand.NewPCG(17, 41)
	for i := 0; i < len(data); i += 8 {
		binary.LittleEndian.PutUint64(data[i:], source.Uint64())
	}
	return data
}

// The peer checks writes and generates reads without emulating storage.
// Its ONDISK bit exercises client completion handling only.
func loadReply(m message.Message, data []byte, send func(message.Message) error) error {
	r, err := osdproto.DecodeServerRequest(m, 0)
	if err != nil {
		return err
	}
	if len(r.Operations) < 1 || len(r.Operations) > loadMaxOperations {
		return fmt.Errorf("unexpected count of %d OSD operations", len(r.Operations))
	}
	results := make([]cephosd.ReplyOperation, len(r.Operations))
	// The writes of one request continue one payload.
	written := data
	for i, op := range r.Operations {
		offset := binary.LittleEndian.Uint64(op.Union[:])
		size := binary.LittleEndian.Uint64(op.Union[8:])
		if (size != 4096 && size != 64<<10 && size != 1<<20) || offset%size != 0 || offset > loadObjectSize-size {
			return fmt.Errorf("unexpected extent %d+%d", offset, size)
		}
		results[i] = cephosd.ReplyOperation{Code: op.Code, Union: op.Union, Flags: op.Flags}
		switch Opcode(op.Code) {
		case Read:
			results[i].Output = data[:size]
		case Write:
			if size > uint64(len(written)) || !bytes.Equal(op.Payload, written[:size]) {
				return errors.New("unexpected write payload")
			}
			written = written[size:]
		default:
			return fmt.Errorf("unexpected opcode %d", op.Code)
		}
	}
	reply, err := osdproto.EncodeServerReply(osdproto.ServerReply{
		PG: r.PG, Object: r.Object, MapEpoch: r.MapEpoch, RetryAttempt: r.RetryAttempt,
		Flags: cephosd.FlagAck | cephosd.FlagOnDisk, Operations: results,
	}, m.Transaction, 0)
	if err != nil {
		return err
	}
	return send(reply)
}

func loadPeer(id int, mode uint32, data []byte) clienttest.Peer {
	if id < 0 {
		return clienttest.Peer{
			Mode: mode, Role: uint8(ceph.EntityTypeMon), Release: 20, FSID: [16]byte{1},
			Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | ceph.EntityTypeOSD,
			Payload: func(tag transport.Tag, p []byte) []byte {
				return clienttest.TransportFeatures(tag, p, 1<<ceph.FeatureOSDHashPSPool)
			},
		}
	}
	return clienttest.Peer{
		Mode: mode, Role: uint8(ceph.EntityTypeOSD), ID: uint64(id),
		Payload: func(tag transport.Tag, p []byte) []byte {
			const features = 1<<ceph.FeatureObjectLocator | 1<<ceph.FeaturePGID64 |
				1<<ceph.FeatureResendOnSplit | 1<<ceph.FeatureOSDHashPSPool |
				1<<ceph.FeatureNewOSDOpEncoding | 1<<ceph.FeatureServerJewel | 1<<ceph.FeatureNewOSDOpReplyEncoding
			return clienttest.TransportFeatures(tag, p, features)
		},
		Service: func(m message.Message, send func(message.Message) error) (bool, error) {
			return true, loadReply(m, data, send)
		},
	}
}

// TestLoadPeerProcess serves only a benchmark subprocess. Sequential setup
// establishes the MON first, then one OSD per worker in target order.
func TestLoadPeerProcess(t *testing.T) {
	if os.Getenv("CEPH_MSGR_LOAD_CHILD") != "1" {
		t.Skip("benchmark subprocess only")
	}
	workers, err := strconv.Atoi(os.Getenv("CEPH_MSGR_LOAD_WORKERS"))
	if err != nil || workers < 1 || workers > 32 {
		t.Fatal("invalid worker count")
	}
	mode, err := strconv.Atoi(os.Getenv("CEPH_MSGR_LOAD_MODE"))
	if err != nil || mode < 1 || mode > 2 {
		t.Fatal("invalid connection mode")
	}
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	if err := listener.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		t.Fatal(err)
	}
	data := loadPayload()
	fmt.Println(listener.Addr())
	var peers sync.WaitGroup
	for id := -1; id < workers; id++ {
		conn, err := listener.Accept()
		if err != nil {
			t.Fatal(err)
		}
		peers.Go(func() {
			peertest.Check(t, clienttest.Daemon(conn, loadPeer(id, uint32(mode), data)))
		})
	}
	peers.Wait()
}

// loadClient is a client of the synthetic peer process with one connection
// per worker. The caller joins its requests before disconnecting.
type loadClient struct {
	ctx         context.Context
	control     *control.Client
	connections []*Connection
	disconnect  func() error
}

// loadRequest addresses the object that worker's connection serves.
func loadRequest(worker int) Request {
	return Request{
		MapEpoch: 5, Object: Object{Pool: 1, Name: "object", Hash: uint32(worker)},
		Placement:  &Placement{PG: PG{Pool: 1, Seed: uint32(worker)}, Primary: int32(worker)},
		Operations: make([]Operation, 1),
	}
}

func dialLoadPeer(b *testing.B, mode string, workers int) *loadClient {
	b.Helper()
	options := controltest.Options(b, 20, [16]byte{1})
	options.EnableOSD, options.MaxOSDConnections = true, workers
	options.OSDProfile = control.OSDProfileReplicatedPGReplyV8
	switch mode {
	case "secure":
		options.ConnectionMode = messenger.SecureMode
	case "crc":
		options.ConnectionMode = messenger.CRCMode
	default:
		b.Fatal("invalid mode")
	}
	executable, err := os.Executable()
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(b.Context(), 2*time.Minute)
	b.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestLoadPeerProcess$", "-test.timeout=2m")
	// Keep the peer unchanged when the client process varies GC settings.
	cmd.Env = append(os.Environ(), "GOGC=100", "GOMEMLIMIT=off", "GOMAXPROCS=2",
		"CEPH_MSGR_LOAD_CHILD=1", "CEPH_MSGR_LOAD_WORKERS="+strconv.Itoa(workers),
		"CEPH_MSGR_LOAD_MODE="+strconv.Itoa(int(options.ConnectionMode)))
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		b.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		b.Fatal(err)
	}
	output := bufio.NewScanner(stdout)
	wait := sync.OnceValue(func() error {
		for output.Scan() {
			if output.Text() != "PASS" {
				b.Log(output.Text())
			}
		}
		return errors.Join(output.Err(), cmd.Wait())
	})
	b.Cleanup(func() {
		cancel()
		_ = wait()
	})
	if !output.Scan() {
		b.Fatal("no load peer address", wait())
	}
	address := output.Text()
	options.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp4", address)
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		b.Fatal(err)
	}
	// Avoid rooting the closed client in a cleanup hook during the
	// post-disconnect heap measurement.
	b.Cleanup(func() {
		if c != nil {
			_ = c.Close()
		}
	})
	l := &loadClient{ctx: ctx, control: c, connections: make([]*Connection, workers)}
	for i := range l.connections {
		l.connections[i], err = Open(ctx, c, Target{ID: int32(i), Address: fmt.Sprintf("192.0.2.1:%d", 6804+i)})
		if err != nil {
			b.Fatal(err)
		}
	}
	l.disconnect = func() error {
		timer := time.AfterFunc(5*time.Second, cancel)
		defer timer.Stop()
		err := c.Close()
		c, l.control = nil, nil
		return errors.Join(err, wait())
	}
	return l
}

// newLoadClient returns a synchronous operation for each independent worker.
// The caller joins workers before disconnecting and excludes setup from timing.
func newLoadClient(b *testing.B, mode string, workers int) (operation func(worker, index, size int, write bool) error, disconnect func() error) {
	b.Helper()
	client := dialLoadPeer(b, mode, workers)
	ctx, conns := client.ctx, client.connections
	random := make([]*rand.Rand, workers)
	requests := make([]Request, workers)
	for i := range workers {
		requests[i] = loadRequest(i)
		random[i] = rand.New(rand.NewPCG(23, uint64(i)))
	}
	data := loadPayload()
	command := ceph.Command{JSON: []byte(`{"prefix":"status"}`)}
	operation = func(worker, index, size int, write bool) error {
		if size == 0 && !write {
			result, err := client.control.MonCommand(ctx, command)
			if err != nil {
				return err
			}
			if result.Code != 0 || string(result.Data) != `{"ok":true}` {
				return errors.New("unexpected MON result")
			}
			return nil
		}
		if size == loadCompound && !write {
			// Two 4 KiB reads share one request.
			requests[worker].Operations = append(requests[worker].Operations[:0],
				Operation{Code: Read, Length: 4096}, Operation{Code: Read, Offset: 4096, Length: 4096})
			reply, err := conns[worker].Request(ctx, requests[worker])
			if err != nil {
				return err
			}
			if len(reply.Operations) != 2 || !bytes.Equal(reply.Operations[0].Data, data[:4096]) ||
				!bytes.Equal(reply.Operations[1].Data, data[:4096]) {
				return errors.New("unexpected compound result")
			}
			return nil
		}
		if size != 4096 && size != 1<<20 {
			return fmt.Errorf("unsupported load size %d", size)
		}
		offset := (index % (loadObjectSize / size)) * size
		if size == 4096 {
			offset = random[worker].IntN(loadObjectSize/size) * size
		}
		op := Operation{Code: Read, Length: uint64(size), Offset: uint64(offset)}
		if write {
			op.Code, op.Data = Write, data[:size]
		}
		requests[worker].Operations = append(requests[worker].Operations[:0], op)
		reply, err := conns[worker].Request(ctx, requests[worker])
		if err != nil {
			return err
		}
		if len(reply.Operations) != 1 || reply.Operations[0].Result != 0 ||
			(!write && !bytes.Equal(reply.Operations[0].Data, data[:size])) {
			return errors.New("unexpected OSD result")
		}
		return nil
	}
	return operation, client.disconnect
}
