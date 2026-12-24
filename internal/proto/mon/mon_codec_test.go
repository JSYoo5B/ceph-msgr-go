package mon

import (
	"bytes"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net/netip"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// monCodecCase is one MON-role message: its encoding and its decoder. Every case is held to
// the same refusals: each truncation, a trailing byte, a compat above the
// head, an older header version, a foreign type and a limit one byte short
// of the frame, header included.
type monCodecCase struct {
	name   string
	build  func(limit uint32) (message.Message, error)
	decode func(message.Message, uint32) (any, error)
	encode func(any, uint32) (message.Message, error)
	// optional is the length of a shorter valid form (a trailing optional
	// field the pinned decoder reads only when bytes remain), or 0.
	optional int
}

const monTestLimit = 1 << 20

var monTestAddrs = []ceph.Address{
	{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.50:3300")},
	{Type: 1, Endpoint: netip.MustParseAddrPort("192.0.2.50:6789")},
}

func monNested() cephmon.MonNestedMessage {
	return cephmon.MonNestedMessage{Transaction: 31, Type: ceph.StatfsMessage, Priority: 127, Version: 2, CompatVersion: 1, SourceType: 8, SourceNum: 4242,
		Flags: 1, Front: []byte("statfs-front"), Data: []byte("d")}
}

func monCodecCases() []monCodecCase {
	fsid := [16]byte{0, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
	nested := monNested()
	var cases []monCodecCase
	add := func(name string, value any, enc func(any, uint32) (message.Message, error), dec func(message.Message, uint32) (any, error)) {
		cases = append(cases, monCodecCase{name: name, build: func(limit uint32) (message.Message, error) { return enc(value, limit) }, decode: dec, encode: enc})
	}
	features := uint64(codec.MonFeatureServerNautilus | codec.MonFeatureMsgAddr2 | codec.MonFeatureMonEnc)
	add("probe", cephmon.MonProbe{FSID: fsid, Op: MonProbeOpReply, Name: "b", Quorum: []int32{0, 2}, MonMap: []byte("monmap"), HasEverJoined: true,
		PaxosFirst: 10, PaxosLast: 20, RequiredFeatures: 0x40, MonRelease: 20, Leader: 0},
		func(v any, l uint32) (message.Message, error) {
			return EncodeMonProbe(v.(cephmon.MonProbe), features, l)
		},
		func(m message.Message, l uint32) (any, error) { return DecodeMonProbe(m, l) })
	add("sync", cephmon.MonSync{Op: MonSyncOpChunk, Cookie: 7, LastCommitted: 41, LastKey: [2]string{"paxos", "41"}, Chunk: []byte("chunk"),
		ReplyTo: cephmon.EntityInst{Type: 1, Num: 1, Address: monTestAddrs[0]}},
		func(v any, l uint32) (message.Message, error) { return EncodeMonSync(v.(cephmon.MonSync), l) },
		func(m message.Message, l uint32) (any, error) { return DecodeMonSync(m, l) })
	add("election", cephmon.MonElection{FSID: fsid, Op: MonElectionOpAck, Epoch: 9, MonMap: []byte("m"), Quorum: []int32{0, 1}, QuorumFeatures: 3,
		Sharing: []byte("s"), MonFeatures: 0xfff, Metadata: map[string]string{"a": "b"}, MonRelease: 20, Scoring: []byte("c"), Strategy: 1},
		func(v any, l uint32) (message.Message, error) { return EncodeMonElection(v.(cephmon.MonElection), l) },
		func(m message.Message, l uint32) (any, error) { return DecodeMonElection(m, l) })
	add("ping", cephmon.MonPing{Op: MonPingOpReply, Stamp: ceph.UTime{Seconds: 1700000000, Nanoseconds: 5}, Tracker: []byte("t"), MinMessageSize: 64, Padding: 64 - 1 - 8 - 4 - 1},
		func(v any, l uint32) (message.Message, error) { return EncodeMonPing(v.(cephmon.MonPing), l) },
		func(m message.Message, l uint32) (any, error) { return DecodeMonPing(m, l) })
	add("paxos", cephmon.MonPaxos{Epoch: 9, Op: MonPaxosOpBegin, FirstCommitted: 100, LastCommitted: 121, PNFrom: 300, PN: 403,
		LeaseTimestamp: ceph.UTime{Seconds: 1, Nanoseconds: 2}, SentTimestamp: ceph.UTime{Seconds: 3, Nanoseconds: 4}, LatestVersion: 122, LatestValue: []byte("l"),
		Values: []cephmon.MonPaxosValue{{Version: 121, Value: []byte("v")}, {Version: 122, Value: []byte{}}}, FeatureMap: []byte("f")},
		func(v any, l uint32) (message.Message, error) { return EncodeMonPaxos(v.(cephmon.MonPaxos), l) },
		func(m message.Message, l uint32) (any, error) { return DecodeMonPaxos(m, l) })
	add("join", cephmon.MonJoin{PaxosVersion: 55, FSID: fsid, Name: "d", Addresses: monTestAddrs, CrushLoc: map[string]string{"host": "h"}, ForceLoc: true},
		func(v any, l uint32) (message.Message, error) { return EncodeMonJoin(v.(cephmon.MonJoin), features, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeMonJoin(m, l) })
	add("forward", cephmon.MonForward{TID: 77, ClientType: 8, ClientAddrs: monTestAddrs, ClientSocketAddr: monTestAddrs[0], Caps: "allow r",
		Message: nested, ConFeatures: 0x3f, Entity: ceph.EntityName{Type: 8, ID: "admin"}},
		func(v any, l uint32) (message.Message, error) {
			return EncodeMonForward(v.(cephmon.MonForward), features, l)
		},
		func(m message.Message, l uint32) (any, error) { return DecodeMonForward(m, l) })
	add("route", cephmon.MonRoute{SessionMonTID: 78, Message: &nested, SendOSDMapFirst: 5},
		func(v any, l uint32) (message.Message, error) { return EncodeMonRoute(v.(cephmon.MonRoute), l) },
		func(m message.Message, l uint32) (any, error) { return DecodeMonRoute(m, l) })
	add("route-none", cephmon.MonRoute{SessionMonTID: 78},
		func(v any, l uint32) (message.Message, error) { return EncodeMonRoute(v.(cephmon.MonRoute), l) },
		func(m message.Message, l uint32) (any, error) { return DecodeMonRoute(m, l) })
	add("timecheck", cephmon.MonTimeCheck2{Op: MonTimeCheckOpReport, Epoch: 9, Round: 7, Timestamp: ceph.UTime{Seconds: 1, Nanoseconds: 2},
		Skews: []cephmon.MonTimeValue{{Rank: 0, Value: 0}, {Rank: 1, Value: -0.0125}}, Latencies: []cephmon.MonTimeValue{{Rank: 0, Value: 0}, {Rank: 1, Value: 0.5}}},
		func(v any, l uint32) (message.Message, error) {
			return EncodeMonTimeCheck2(v.(cephmon.MonTimeCheck2), l)
		},
		func(m message.Message, l uint32) (any, error) { return DecodeMonTimeCheck2(m, l) })
	add("scrub", cephmon.MonScrub{Op: MonScrubOpResult, Version: 120, PrefixCRC: []cephmon.MonScrubCRC{{Prefix: "monmap", CRC: 1}, {Prefix: "osdmap", CRC: 2}},
		PrefixKeys: []cephmon.MonScrubKeys{{Prefix: "monmap", Keys: 4}}, NumKeys: -1, Key: [2]string{"osdmap", "full_5"}},
		func(v any, l uint32) (message.Message, error) { return EncodeMonScrub(v.(cephmon.MonScrub), l) },
		func(m message.Message, l uint32) (any, error) { return DecodeMonScrub(m, l) })
	add("global-id", cephmon.MonGlobalID{PaxosVersion: 60, OldMaxID: 14096},
		func(v any, l uint32) (message.Message, error) { return EncodeMonGlobalID(v.(cephmon.MonGlobalID), l) },
		func(m message.Message, l uint32) (any, error) { return DecodeMonGlobalID(m, l) })
	add("used-pending-keys", cephmon.MonUsedPendingKeys{PaxosVersion: 1, Keys: []cephmon.MonUsedPendingKey{
		{Entity: ceph.EntityName{Type: 4, ID: "3"}, Key: cephmon.CryptoKey{Type: 1, Created: ceph.UTime{Seconds: 1, Nanoseconds: 2}, Secret: bytes.Repeat([]byte{7}, 16)}},
		{Entity: ceph.EntityName{Type: 8, ID: "admin"}, Key: cephmon.CryptoKey{Type: 1, Secret: bytes.Repeat([]byte{8}, 16)}}}},
		func(v any, l uint32) (message.Message, error) {
			return EncodeMonUsedPendingKeys(v.(cephmon.MonUsedPendingKeys), l)
		},
		func(m message.Message, l uint32) (any, error) { return DecodeMonUsedPendingKeys(m, l) })
	add("health-checks", cephmon.MonHealthChecks{PaxosVersion: 61, HealthChecks: []byte{1, 1, 4, 0, 0, 0, 0, 0, 0, 0}},
		func(v any, l uint32) (message.Message, error) {
			return EncodeMonHealthChecks(v.(cephmon.MonHealthChecks), l)
		},
		func(m message.Message, l uint32) (any, error) { return DecodeMonHealthChecks(m, l) })
	add("log-ack", cephmon.LogAck{FSID: fsid, Last: 88, Channel: "cluster", HasChannel: true},
		func(v any, l uint32) (message.Message, error) { return EncodeLogAck(v.(cephmon.LogAck), l) },
		func(m message.Message, l uint32) (any, error) { return DecodeLogAck(m, l) })
	cases[len(cases)-1].optional = 24 // MLogAck::decode_payload reads channel only if bytes remain
	return cases
}

func TestMonCodecsRoundTripAndRefuse(t *testing.T) {
	for _, c := range monCodecCases() {
		t.Run(c.name, func(t *testing.T) {
			m, err := c.build(monTestLimit)
			if err != nil {
				t.Fatal(err)
			}
			v, err := c.decode(m, monTestLimit)
			if err != nil {
				t.Fatal("decode", err)
			}
			again, err := c.encode(v, monTestLimit)
			if err != nil || !bytes.Equal(again.Front, m.Front) || again.Version != m.Version || again.CompatVersion != m.CompatVersion {
				t.Fatalf("re-encode differs: %v", err)
			}
			// Exactly at the limit, header included; one byte less is refused.
			exact := uint32(m.FrameSize())
			if _, err := c.decode(m, exact); err != nil {
				t.Fatal("at limit", err)
			}
			if _, err := c.decode(m, exact-1); !errors.Is(err, wire.ErrLimit) {
				t.Fatal("over limit", err)
			}
			if _, err := c.build(exact - 1); !errors.Is(err, wire.ErrLimit) {
				t.Fatal("encode over limit", err)
			}
			for n := 0; n < len(m.Front); n++ {
				short := m
				short.Front = m.Front[:n]
				if _, err := c.decode(short, monTestLimit); err == nil && (c.optional == 0 || n != c.optional) {
					t.Fatalf("truncated to %d admitted", n)
				}
			}
			trailing := m
			trailing.Front = append(bytes.Clone(m.Front), 0)
			if _, err := c.decode(trailing, monTestLimit); err == nil {
				t.Fatal("trailing byte admitted")
			}
			above := m
			above.CompatVersion = m.Version + 1
			if _, err := c.decode(above, monTestLimit); !errors.Is(err, ceph.ErrMonMessageVersion) {
				t.Fatal("compat above head", err)
			}
			if m.Version > 1 {
				older := m
				older.Version = max(m.CompatVersion, 1)
				if older.Version == m.Version {
					older.Version--
				}
				if _, err := c.decode(older, monTestLimit); !errors.Is(err, ceph.ErrMonMessageVersion) {
					t.Fatal("older version", err)
				}
			}
			foreign := m
			foreign.Type++
			if _, err := c.decode(foreign, monTestLimit); err == nil {
				t.Fatal("foreign type admitted")
			}
			extra := m
			extra.Middle = []byte{1}
			if _, err := c.decode(extra, monTestLimit); err == nil {
				t.Fatal("middle segment admitted")
			}
		})
	}
}

// TestMonNestedMessageBounds refuses nested lengths that disagree with the
// nested header or run past the message.
func TestMonNestedMessageBounds(t *testing.T) {
	n := monNested()
	m, err := EncodeMonRoute(cephmon.MonRoute{SessionMonTID: 1, Message: &n}, monTestLimit)
	if err != nil {
		t.Fatal(err)
	}
	// The nested header starts after the TID (8), the unset entity_inst_t
	// (1+8+1+6+4+4+4+28) and the presence byte.
	start := 8 + 56 + 1
	// The native inner messages can have two empty segments. Exercise
	// each public footer field with a different checksum.
	footer := bytes.Clone(m.Front)
	copy(footer[start+53:], []byte{1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0})
	changed := m
	changed.Front = footer
	got, err := DecodeMonRoute(changed, monTestLimit)
	if err != nil || got.Message == nil || got.Message.FrontCRC != 1 || got.Message.MiddleCRC != 2 || got.Message.DataCRC != 3 {
		t.Fatalf("nested CRCs: %+v %v", got.Message, err)
	}
	for _, offset := range []int{22, 26, 30} {
		bad := m
		bad.Front = bytes.Clone(m.Front)
		bad.Front[start+offset]++
		if _, err := DecodeMonRoute(bad, monTestLimit); err == nil {
			t.Fatalf("nested length at %d disagreeing with its segment admitted", offset)
		}
	}
	huge := m
	huge.Front = bytes.Clone(m.Front)
	// The front segment's own length prefix, after the 53-byte header and
	// the 13-byte footer.
	copy(huge.Front[start+66:], []byte{0xff, 0xff, 0xff, 0x7f})
	if _, err := DecodeMonRoute(huge, monTestLimit); err == nil {
		t.Fatal("nested segment past the message admitted")
	}
	big := monNested()
	big.Front = make([]byte, 4096)
	if _, err := EncodeMonForward(cephmon.MonForward{Message: big}, codec.MonFeatureServerNautilus|codec.MonFeatureMsgAddr2, 4000); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("nested message over the limit", err)
	}
}

// TestMonDecodedValues spot-checks decoded fields against the values
// encoded, beyond the byte-level round trip.
func TestMonDecodedValues(t *testing.T) {
	for _, c := range monCodecCases() {
		m, _ := c.build(monTestLimit)
		v, err := c.decode(m, monTestLimit)
		if err != nil {
			t.Fatal(c.name, err)
		}
		switch got := v.(type) {
		case cephmon.MonRoute:
			if c.name == "route" && (got.Message == nil || !bytes.Equal(got.Message.Front, monNested().Front) || got.Message.Transaction != 31) {
				t.Fatal("route nested", got.Message)
			}
		case cephmon.MonPaxos:
			if !reflect.DeepEqual(got.Values[0], cephmon.MonPaxosValue{Version: 121, Value: []byte("v")}) {
				t.Fatal("paxos values", got.Values)
			}
		case cephmon.MonTimeCheck2:
			if got.Skews[1].Value != -0.0125 || got.Latencies[1].Value != 0.5 {
				t.Fatal("timecheck values", got)
			}
		}
	}
}

// TestMonContentRefusals covers content a pinned encoder cannot produce.
func TestMonContentRefusals(t *testing.T) {
	if _, err := EncodeMonPaxos(cephmon.MonPaxos{Values: []cephmon.MonPaxosValue{{Version: 2}, {Version: 1}}}, monTestLimit); !errors.Is(err, ceph.ErrMonMessageContent) {
		t.Fatal("unsorted Paxos values", err)
	}
	if _, err := EncodeMonProbe(cephmon.MonProbe{MonMap: []byte{1}}, codec.MonFeatureMsgAddr2, monTestLimit); !errors.Is(err, ceph.ErrMonMessageFeature) {
		t.Fatal("probe MonMap without MONENC", err)
	}
	if _, err := EncodeMonMap(nil, codec.MonFeatureMonEnc, monTestLimit); !errors.Is(err, ceph.ErrMonMessageFeature) {
		t.Fatal("monmap without MSG_ADDR2", err)
	}
	if _, err := EncodeMonMDSMap(cephmon.MonMDSMap{}, codec.MonFeaturePGID64|codec.MonFeatureMsgAddr2|codec.MonFeatureServerNautilus, monTestLimit); !errors.Is(err, ceph.ErrMonMessageFeature) {
		t.Fatal("mdsmap without MDSENC", err)
	}
	if _, err := EncodeMonOSDMap(nil, codec.MonFeaturePGID64|codec.MonFeatureOSDEnc, monTestLimit); !errors.Is(err, ceph.ErrMonMessageFeature) {
		t.Fatal("osdmap without PGPOOL3", err)
	}
}
