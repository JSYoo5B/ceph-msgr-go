package ceph

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// FSID is a cluster's UUID (uuid_d, include/uuid.h) in its wire order. Its
// text form, also its JSON form, is the canonical lower-case 36-character
// UUID.
type FSID [16]byte

var (
	errFSID     = errors.New("ceph: invalid FSID")
	errZeroFSID = errors.New("ceph: zero FSID")
)

// ParseFSID parses a nonzero cluster UUID in hyphenated 36-character form.
// Hexadecimal digits may be upper or lower case.
func ParseFSID(s string) (FSID, error) {
	id, err := parseFSID(s)
	if err == nil && id == (FSID{}) {
		err = errZeroFSID
	}
	return id, err
}

func parseFSID(s string) (FSID, error) {
	var id FSID
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return FSID{}, errFSID
	}
	p, err := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
	if err != nil || len(p) != 16 {
		return FSID{}, errFSID
	}
	copy(id[:], p)
	return id, nil
}

// String formats the FSID in the canonical lower-case 36-character form.
func (f FSID) String() string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", f[:4], f[4:6], f[6:8], f[8:10], f[10:])
}

// MarshalText is the canonical form, also for the zero FSID.
func (f FSID) MarshalText() ([]byte, error) { return []byte(f.String()), nil }

// UnmarshalText accepts the same case-insensitive UUID syntax as ParseFSID
// and also accepts the zero FSID. Invalid input leaves the receiver unchanged.
func (f *FSID) UnmarshalText(text []byte) error {
	id, err := parseFSID(string(text))
	if err != nil {
		return err
	}
	*f = id
	return nil
}
