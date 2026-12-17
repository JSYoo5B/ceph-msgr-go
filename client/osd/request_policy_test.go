package osd

import "github.com/JSYoo5B/ceph-msgr-go/client/control"

func preflightConnection() *Connection {
	o := backoffUnitConnection()
	o.features = nativeReplyV8Connection(control.OSDProfileReplicatedPG).features
	return o
}

// Supply the common v8 envelope for tests focused on operation policy.
func (o *Connection) checkOptions(r Request) error {
	if r.MapEpoch == 0 {
		r.MapEpoch = 17
	}
	if r.Object.Name == "" {
		r.Object = Object{Pool: 7, Name: "object"}
	}
	var placement Placement
	if r.Placement != nil {
		placement = *r.Placement
	}
	placement.PG.Pool = uint64(r.Object.Pool)
	placement.Primary = o.target.ID
	r.Placement = &placement
	in, err := o.requestInput(r)
	if err != nil {
		return err
	}
	_, err = o.prepare(in, r.Placement)
	return err
}
