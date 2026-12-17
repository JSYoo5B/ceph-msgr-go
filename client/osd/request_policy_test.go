package osd

import (
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// Exercise individual rules on partial requests without requiring a live profile.
func (o *Connection) checkOptions(r Request) error {
	in, err := o.requestInput(r)
	if err != nil {
		return err
	}
	if err = osdproto.ValidateIgnoreCache(in, o.features); err != nil {
		return err
	}
	if err = osdproto.ValidateCacheRequest(in, o.features); err != nil {
		return err
	}
	if err = osdproto.ValidateTierRequest(in); err != nil {
		return err
	}
	if err = osdproto.ValidateChecksumCompoundRequest(in); err != nil {
		return err
	}
	if err = osdproto.ValidateSparseReadCompoundRequest(in); err != nil {
		return err
	}
	if r.Placement != nil && r.Placement.Erasure && osdproto.ErasureReexecutedVector(in.Operations) {
		return cephosd.ErrOperation
	}
	return nil
}
func checkChunkInput(r Request) error {
	in, err := wireRequest(r)
	if err != nil {
		return err
	}
	if err = osdproto.ValidateSetChunkRequest(in); err != nil {
		return err
	}
	_, _, err = osdproto.ValidateOperations(in.Operations, ^uint32(0))
	return err
}
