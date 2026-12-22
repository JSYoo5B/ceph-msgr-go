// Package command declares the decoded data of the command messages every
// Ceph daemon answers (MMonCommand, MMgrCommand and MCommand). The types are
// plain wire values of the pinned Ceph v20.2.4 reference; encoding, version
// handling and admission are internal to this module, and the entry points
// in client/* and daemon/* send and receive these values.
package command
