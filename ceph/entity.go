package ceph

import "strconv"

// Entity types are Ceph's CEPH_ENTITY_TYPE_* values
// (ceph/ceph/blob/v20.2.4/src/include/msgr.h). CephX also uses them as
// service bits: a service mask is the OR of the entity types of its services.
// The msgr2 wire carries an entity type as a u8, CephX and entity names as a
// u32.
const (
	// EntityTypeMon identifies a MON principal.
	EntityTypeMon uint32 = 0x01
	// EntityTypeMDS identifies an MDS principal.
	EntityTypeMDS uint32 = 0x02
	// EntityTypeOSD identifies an OSD principal.
	EntityTypeOSD uint32 = 0x04
	// EntityTypeClient identifies a CLIENT principal.
	EntityTypeClient uint32 = 0x08
	// EntityTypeMgr identifies an MGR principal.
	EntityTypeMgr uint32 = 0x10
	// EntityTypeAuth identifies an AUTH principal.
	EntityTypeAuth uint32 = 0x20
)

// EntityName is a Ceph entity name (EntityName, common/entity_name.h): its
// entity type and ID, "" for the shared mon. name.
type EntityName struct {
	Type uint32
	ID   string
}

// String formats the name as Ceph does, "<type>.<id>"; a type outside the
// constants above formats as "type<N>".
func (n EntityName) String() string {
	var name string
	switch n.Type {
	case EntityTypeMon:
		name = "mon"
	case EntityTypeMDS:
		name = "mds"
	case EntityTypeOSD:
		name = "osd"
	case EntityTypeClient:
		name = "client"
	case EntityTypeMgr:
		name = "mgr"
	case EntityTypeAuth:
		name = "auth"
	default:
		name = "type" + strconv.FormatUint(uint64(n.Type), 10)
	}
	return name + "." + n.ID
}
