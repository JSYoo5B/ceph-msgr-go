package maps

import (
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Mon holds the decoded monitor map and release admission metadata.
type Mon struct {
	FSID           ceph.FSID
	Epoch          uint32
	AuthEpoch      uint32
	MinimumRelease uint8
	Members        []MonMember
	Addresses      []ceph.Address
}

// MonMember retains the name, current rank and complete advertised address
// vector. Members appear in rank order; Addresses on Mon contains only usable
// msgr2 endpoints for bootstrap.
type MonMember struct {
	Name      string
	Rank      uint32
	Addresses []ceph.Address
}

// DecodeMon applies client admission and returns no partial map on failure.
func DecodeMon(front []byte, limit uint32) (Mon, error) {
	return decodeMon(front, limit, ceph.ReleaseQuincy)
}

// DecodeDaemonMon requires Tentacle or later for all daemon roles.
func DecodeDaemonMon(front []byte, limit uint32) (Mon, error) {
	return decodeMon(front, limit, ceph.ReleaseTentacle)
}

func decodeMon(front []byte, limit uint32, minimum uint8) (result Mon, err error) {
	defer func() {
		if !errors.Is(err, ceph.ErrRelease) {
			codec.WrapDecode("MON map", &err)
		}
	}()
	var m Mon
	outer := wire.NewDecoderLimit(front, codec.Limit(limit))
	blob := outer.Bytes()
	if err := outer.Done(); err != nil {
		return Mon{}, err
	}
	d := wire.NewDecoderLimit(blob, codec.Limit(limit))
	v, p := d.Struct(10)
	if err := d.Done(); err != nil {
		return Mon{}, err
	}
	if v < 7 {
		return Mon{}, wire.ErrVersion
	}
	copy(m.FSID[:], p.Raw(16))
	m.Epoch = p.U32()
	p.Raw(16) // last_changed and created
	for i := 0; i < 2; i++ {
		_, features := p.Struct(1)
		features.U64()
		p.Fail(features.Err())
	}
	n := p.Count(10, 1024)
	byName := make(map[string][]ceph.Address, n)
	for i := 0; i < n && p.Err() == nil; i++ {
		name := p.String()
		_, info := p.Struct(6)
		infoName := info.String()
		addrs := codec.DecodeAddresses(info)
		p.Fail(info.Err())
		if err := p.Err(); err != nil {
			return Mon{}, err
		}
		if name != infoName {
			return Mon{}, errors.New("ceph: inconsistent monitor name")
		}
		if _, exists := byName[name]; exists {
			return Mon{}, errors.New("ceph: duplicate monitor name")
		}
		byName[name] = addrs
	}
	ranks := p.Count(4, 1024)
	if err := p.Err(); err != nil {
		return Mon{}, err
	}
	// Tentacle MonMap add/remove/rename keep ranks.size() == mon_info.size().
	// Together with the checks below, ranks must cover every member once.
	if ranks != len(byName) {
		return Mon{}, errors.New("ceph: incomplete monitor ranks")
	}
	m.Members = make([]MonMember, 0, ranks)
	seen := make(map[string]bool)
	for i := 0; i < ranks; i++ {
		name := p.String()
		if err := p.Err(); err != nil {
			return Mon{}, err
		}
		addrs, ok := byName[name]
		if !ok || seen[name] {
			return Mon{}, errors.New("ceph: invalid monitor ranks")
		}
		seen[name] = true
		m.Members = append(m.Members, MonMember{Name: name, Rank: uint32(i), Addresses: addrs})
		for _, a := range addrs {
			if a.Type == ceph.AddressMsgr2 && a.Endpoint.IsValid() {
				m.Addresses = append(m.Addresses, a)
			}
		}
	}
	m.MinimumRelease = p.U8()
	if v >= 8 {
		n := p.Count(4, 1024) // removed ranks
		for i := 0; i < n; i++ {
			p.U32()
		}
		p.U8() // election strategy
		n = p.Count(4, 1024)
		for i := 0; i < n; i++ {
			_ = p.String() // disallowed leaders
		}
	}
	if v >= 9 {
		p.Bool() // stretch mode
		_ = p.String()
		n := p.Count(4, 1024)
		for i := 0; i < n; i++ {
			_ = p.String() // stretch marked-down monitors
		}
	}
	if v >= 10 {
		m.AuthEpoch = p.U32()
	}
	if err := p.Err(); err != nil {
		return Mon{}, err
	}
	if m.MinimumRelease < minimum {
		return Mon{}, fmt.Errorf("%w: got %d, require at least %d", ceph.ErrRelease, m.MinimumRelease, minimum)
	}
	if m.FSID == (ceph.FSID{}) || len(m.Addresses) == 0 {
		return Mon{}, errors.New("ceph: empty monitor map")
	}
	// The envelope permits unrelated appended cipher policy and future fields.
	return m, nil
}

// NullMgrEpoch is the epoch of MgrMap::create_null_mgrmap, the empty map a
// MON sends directly to a MGR whose beacon claims availability without being
// the pending active daemon (ceph/ceph/blob/v20.2.4/src/mon/MgrMonitor.cc
// prepare_beacon). It is the largest representable epoch, not a committed one.
const NullMgrEpoch = ^uint32(0)

// DecodeMgr reads a manager map. An error can leave a partial map that the caller must discard.
func DecodeMgr(front []byte, limit uint32) (result cephmaps.Mgr, err error) {
	defer codec.WrapDecode("MGR map", &err)
	var m cephmaps.Mgr
	d := wire.NewDecoderLimit(front, codec.Limit(limit))
	v, p := d.Struct(14)
	if err := d.Done(); err != nil {
		return m, err
	}
	if v < 6 {
		return m, wire.ErrVersion
	}
	m.Epoch = p.U32()
	all := codec.DecodeAddresses(p)
	m.GlobalID = p.U64()
	m.Available = p.Bool()
	m.Name = p.String()
	n := p.Count(26, 65536) // uint64 key, envelope header, gid and name length
	if n > 0 {
		m.Standbys = make([]cephmaps.Standby, 0, n)
	}
	for i := 0; i < n && p.Err() == nil; i++ {
		p.U64() // StandbyInfo map key; the CLI exposes the value's gid.
		version, info := p.Struct(4)
		standby := cephmaps.Standby{GlobalID: info.U64(), Name: info.String()}
		if version >= 2 {
			decodeModuleOptionStrings(info) // legacy module-name set
		}
		if version >= 3 {
			standby.Modules = decodeModuleInfos(info)
		}
		if version >= 4 {
			standby.Features = info.U64()
		}
		p.Fail(info.Err())
		if p.Err() == nil {
			m.Standbys = append(m.Standbys, standby)
		}
		// Struct consumes the complete envelope, including appended fields.
	}
	n = p.Count(4, 65536)
	if n > 0 {
		m.EnabledModules = make([]string, 0, n)
	}
	for i := 0; i < n && p.Err() == nil; i++ {
		name := p.String()
		if p.Err() == nil {
			m.EnabledModules = append(m.EnabledModules, name)
		}
	}
	m.Services = codec.DecodeSortedStringMap(p, codec.MaxMgrMapEntries, nil)
	m.AvailableModules = decodeModuleInfos(p)
	if v >= 7 {
		m.ActiveChange = codec.DecodeUTime(p)
	}
	if v >= 8 {
		n := p.Count(8, 65536) // release code and module-set count
		if n > 0 {
			m.AlwaysOnModules = make(map[uint32][]string, n)
		}
		for i := 0; i < n && p.Err() == nil; i++ {
			release := p.U32()
			modules := decodeModuleOptionStrings(p)
			if p.Err() == nil {
				m.AlwaysOnModules[release] = modules
			}
		}
	}
	if v >= 9 {
		m.ActiveFeatures = p.U64()
	}
	if v >= 10 {
		m.LastFailureOSDEpoch = p.U32()
	}
	if v >= 11 {
		n := p.Count(5, 65536) // address vectors, not MGR connection targets
		for i := 0; i < n && p.Err() == nil; i++ {
			addresses := codec.DecodeAddresses(p)
			if p.Err() == nil {
				m.Clients = append(m.Clients, cephmaps.MgrClient{Addresses: addresses})
			}
		}
	}
	if v >= 12 {
		n := p.Count(4, 65536) // client names
		for i := 0; i < n && p.Err() == nil; i++ {
			name := p.String()
			if i < len(m.Clients) {
				m.Clients[i].Name = name
			}
		}
		if p.Err() == nil && n != len(m.Clients) {
			p.Fail(errors.New("ceph: manager client address/name count mismatch"))
		}
	}
	if v >= 13 {
		m.Flags = p.U64()
	}
	if v >= 14 {
		m.ForceDisabledModules = decodeModuleOptionStrings(p)
	}
	m.ActiveAddresses = all
	for _, a := range all {
		if a.Type == ceph.AddressMsgr2 && a.Endpoint.IsValid() {
			m.Addresses = append(m.Addresses, a)
		}
	}
	if err := p.Err(); err != nil {
		return m, err
	}
	// MgrMonitor copies the beacon's addresses independently of availability.
	// Zero GID denotes no active daemon (v20.2.6 src/mon/MgrMonitor.cc).
	if m.Available && m.GlobalID == 0 {
		return m, errors.New("ceph: invalid active manager")
	}
	return m, nil // Compatible future fields remain in the consumed envelope.
}

// decodeModuleInfos reads a vector of MgrMap::ModuleInfo (envelope 2/1).
func decodeModuleInfos(p *wire.Decoder) []cephmaps.ModuleInfo {
	n := p.Count(15, 65536) // envelope, name/error lengths and can_run
	if n == 0 {
		return nil
	}
	modules := make([]cephmaps.ModuleInfo, 0, n)
	for i := 0; i < n && p.Err() == nil; i++ {
		version, info := p.Struct(2)
		module := cephmaps.ModuleInfo{Name: info.String(), CanRun: info.Bool(), ErrorString: info.String()}
		if version >= 2 && info.Err() == nil {
			n := info.Count(52, 65536) // map key, envelope and minimum ModuleOption body
			if n > 0 {
				module.Options = make(map[string]cephmaps.ModuleOption, n)
			}
			for j := 0; j < n && info.Err() == nil; j++ {
				name := info.String()
				option := decodeModuleOption(info)
				if info.Err() == nil {
					module.Options[name] = option
				}
			}
		}
		p.Fail(info.Err())
		if p.Err() == nil {
			modules = append(modules, module)
		}
		// Unrelated appended fields remain in the consumed child envelope.
	}
	return modules
}

func decodeModuleOption(d *wire.Decoder) cephmaps.ModuleOption {
	_, p := d.Struct(1)
	option := cephmaps.ModuleOption{
		Name:         p.String(),
		Type:         p.U8(),
		Level:        p.U8(),
		Flags:        p.U32(),
		DefaultValue: p.String(),
		Min:          p.String(),
		Max:          p.String(),
	}
	option.EnumAllowed = decodeModuleOptionStrings(p)
	option.Description = p.String()
	option.LongDescription = p.String()
	option.Tags = decodeModuleOptionStrings(p)
	option.SeeAlso = decodeModuleOptionStrings(p)
	d.Fail(p.Err())
	return option
}

func decodeModuleOptionStrings(p *wire.Decoder) []string {
	n := p.Count(4, 65536)
	if n == 0 {
		return nil
	}
	strings := make([]string, 0, n)
	for i := 0; i < n && p.Err() == nil; i++ {
		value := p.String()
		if p.Err() == nil {
			strings = append(strings, value)
		}
	}
	return strings
}
