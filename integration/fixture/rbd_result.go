package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

type rbdNativeIdentity struct {
	Action         string `json:"action"`
	Token          string `json:"token"`
	RequestID      int64  `json:"request_id"`
	Pool           string `json:"pool"`
	PoolID         int64  `json:"pool_id"`
	NativeGlobalID uint64 `json:"native_global_id"`
}

func (id rbdNativeIdentity) matches(action, token string, request int64, pool string) bool {
	return id.Action == action && id.Token == token && id.RequestID == request && id.Pool == pool && id.PoolID >= 0 && id.NativeGlobalID != 0
}

func (id rbdNativeIdentity) distinctPool(second int64) bool {
	return second >= 0 && second != id.PoolID
}

// Decode one complete document. Decoder errors can quote untrusted field names.
func decodeRBDResult(kind string, data []byte, dst any) error {
	if len(data) == 0 || len(data) > rbdBaseJSONLimit || !json.Valid(data) {
		return fmt.Errorf("native RBD %s output exceeds its bound or is invalid", kind)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return fmt.Errorf("native RBD %s output fields differ", kind)
	}
	return nil
}

type rbdImageHeader struct {
	ImageID      string `json:"image_id"`
	HeaderObject string `json:"header_object"`
	Features     uint64 `json:"features"`
}

func (h rbdImageHeader) validHeader(features uint64, prefix string) bool {
	return h.ImageID != "" && !strings.ContainsAny(h.ImageID, "./ \x00") && h.HeaderObject == "rbd_header."+h.ImageID &&
		prefix == "rbd_data."+h.ImageID && h.Features == features
}

// Base, write and lock observe a parentless image with a single stripe.
// Journal reports a narrower stat and does not report the stripe layout.
type rbdParentlessImage struct {
	rbdImageHeader
	IDObject    string       `json:"id_object"`
	Stat        *rbdBaseStat `json:"stat"`
	StripeUnit  uint64       `json:"stripe_unit"`
	StripeCount uint64       `json:"stripe_count"`
}

func (im rbdParentlessImage) validParentlessImage(image string, order int, features uint64) bool {
	s := im.Stat
	return s != nil && im.validHeader(features, s.Prefix) && im.IDObject == "rbd_id."+image &&
		s.Order == order && s.ObjectSize == 1<<order && s.ParentPool == ^uint64(0) && s.ParentName == "" &&
		im.StripeUnit == s.ObjectSize && im.StripeCount == 1
}

func rbdSingleSnapshot(snaps []rbdBaseSnapshot, name string, size uint64) bool {
	return len(snaps) == 1 && snaps[0].Name == name && snaps[0].ID != 0 && snaps[0].Size == size && snaps[0].Namespace == 0
}
