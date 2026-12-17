package maps

import (
	"maps"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// mgrBeaconPriority is CEPH_MSG_PRIO_HIGH, the MMgrBeacon constructor's.
const mgrBeaconPriority uint16 = 196

// EncodeMgrBeacon encodes MMgrBeacon header 11/8 in the pinned field order
// (ceph/ceph/blob/v20.2.4/src/messages/MMgrBeacon.h encode_payload): Paxos
// prefix, server_addrs, gid, available, name, fsid, the legacy module-name
// set, command_descs, metadata, services, modules, mgr_features,
// clients_addrs and clients_names. Ceph sets and maps encode sorted; the
// legacy name set, every map and each ModuleOption set (enum_allowed, tags,
// see_also) are therefore sorted and deduplicated here. Modules, command
// descriptors and addresses keep the caller's order. Clients are a native
// multimap: they are ordered by name, keeping the caller's order among equal
// names, with their names and address vectors in two parallel lists.
//
// limit bounds the deduplication scratch of the sets: a set keeps an index
// of its distinct entries only, so a repeated entry costs a lookup and no
// copy, and once the distinct entries of all sets would exceed limit bytes
// encoded the beacon is refused as wire.ErrLimit (the frame could not fit).
// The caller bounds every other collection before calling, from its
// constant per-element size; the encoded front is the caller's to check.
func EncodeMgrBeacon(b cephmaps.MgrBeacon, limit uint32) (message.Message, error) {
	sets := &setBudget{remaining: uint64(limit)}
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, 0)
	codec.EncodeAddresses(&e, b.ServerAddresses)
	e.U64(b.GlobalID)
	if b.Available {
		e.U8(1)
	} else {
		e.U8(0)
	}
	e.String(b.Name)
	e.Raw(b.FSID[:])
	names := make([]string, 0, len(b.Modules))
	for _, module := range b.Modules {
		names = append(names, module.Name)
	}
	sets.encode(&e, names)
	e.U32(uint32(len(b.Commands)))
	for _, command := range b.Commands {
		body := wire.Encoder{}
		body.String(command.Command)
		body.String(command.Help)
		body.String(command.Module)
		body.String(command.Permissions)
		body.String("cli,rest") // MonCommand::encode_bare's removed availability field
		body.U64(command.Flags)
		e.Struct(1, 1, body.Data)
	}
	encodeStringMap(&e, b.Metadata)
	encodeStringMap(&e, b.Services)
	e.U32(uint32(len(b.Modules)))
	for _, module := range b.Modules {
		encodeModuleInfo(&e, module, sets)
	}
	e.U64(b.Features)
	clients := slices.Clone(b.Clients)
	slices.SortStableFunc(clients, func(a, b cephmaps.MgrClient) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		}
		return 0
	})
	e.U32(uint32(len(clients)))
	for _, client := range clients {
		codec.EncodeAddresses(&e, client.Addresses)
	}
	e.U32(uint32(len(clients)))
	for _, client := range clients {
		e.String(client.Name)
	}
	if sets.err != nil {
		return message.Message{}, sets.err
	}
	return message.Message{Type: ceph.MgrBeaconMessage, Version: 11, CompatVersion: 8, Priority: mgrBeaconPriority, Front: e.Data}, nil
}

// setBudget is the encoded bytes the distinct entries of the beacon's sets
// may still take.
type setBudget struct {
	remaining uint64
	err       error
}

// encode writes values as a std::set: sorted and deduplicated. Only the
// distinct entries are indexed, each charged its encoded size against the
// budget before it is kept, so the scratch stays within the bytes that can
// fit whatever the number of repeats.
func (b *setBudget) encode(e *wire.Encoder, values []string) {
	if b.err != nil {
		return
	}
	seen := make(map[string]struct{})
	var distinct []string
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		size := 4 + uint64(len(value))
		if size > b.remaining {
			b.err = wire.ErrLimit
			return
		}
		b.remaining -= size
		seen[value] = struct{}{}
		distinct = append(distinct, value)
	}
	slices.Sort(distinct)
	e.U32(uint32(len(distinct)))
	for _, value := range distinct {
		e.String(value)
	}
}

func encodeStringMap(e *wire.Encoder, values map[string]string) {
	e.U32(uint32(len(values)))
	for _, key := range slices.Sorted(maps.Keys(values)) {
		e.String(key)
		e.String(values[key])
	}
}

// encodeModuleInfo is MgrMap::ModuleInfo::encode, envelope 2/1, with its
// options map sorted by key.
func encodeModuleInfo(e *wire.Encoder, module cephmaps.ModuleInfo, sets *setBudget) {
	body := wire.Encoder{}
	body.String(module.Name)
	if module.CanRun {
		body.U8(1)
	} else {
		body.U8(0)
	}
	body.String(module.ErrorString)
	body.U32(uint32(len(module.Options)))
	for _, key := range slices.Sorted(maps.Keys(module.Options)) {
		body.String(key)
		encodeModuleOption(&body, module.Options[key], sets)
	}
	e.Struct(2, 1, body.Data)
}

// encodeModuleOption is MgrMap::ModuleOption::encode, envelope 1/1.
func encodeModuleOption(e *wire.Encoder, option cephmaps.ModuleOption, sets *setBudget) {
	body := wire.Encoder{}
	body.String(option.Name)
	body.U8(option.Type)
	body.U8(option.Level)
	body.U32(option.Flags)
	body.String(option.DefaultValue)
	body.String(option.Min)
	body.String(option.Max)
	sets.encode(&body, option.EnumAllowed)
	body.String(option.Description)
	body.String(option.LongDescription)
	sets.encode(&body, option.Tags)
	sets.encode(&body, option.SeeAlso)
	e.Struct(1, 1, body.Data)
}
