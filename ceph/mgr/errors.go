package mgr

import "errors"

// ErrNoMsgr2Address means the active MGR or supplied target has no msgr2
// address. No connection was attempted. A later MgrMap may supply one.
var ErrNoMsgr2Address = errors.New("ceph: no msgr2 MGR address")

// ErrMgrCounterSchema reports packed MGR report counters that do not match
// the declarations of their connection.
var ErrMgrCounterSchema = errors.New("ceph messenger: MGR report counters do not match their declarations")

// ErrMgrCounterSchemaLimit refuses a report whose new counter declarations
// would take one connection's retained counter types or path bytes past their
// bound. The refusal also wraps wire.ErrLimit.
var ErrMgrCounterSchemaLimit = errors.New("ceph messenger: MGR counter declarations exceed the connection's bound")

// ErrServiceRegistration refuses MGR service registration data the MGR would
// not accept or that exceeds the registration bounds: a service or daemon
// name, metadata or status map, or an encoded message out of range, or a
// metadata update with empty metadata, which the MGR would ignore.
var ErrServiceRegistration = errors.New("ceph messenger: invalid MGR service registration data")
