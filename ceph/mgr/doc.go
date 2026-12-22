// Package mgr declares the decoded data of the MGR protocol messages the
// library sends and receives: a daemon's MMgrOpen, MMgrReport, MMgrUpdate and
// MPGStats to the MGR, the MGR's MMgrConfigure, and the MGR's MMonMgrReport
// to the MON. The types are plain wire values of the pinned Ceph v20.2.4 reference,
// with raw fields for the structures the library does not decode. Encoding,
// version handling and admission are internal to this module, and the entry
// points in daemon/* send and receive these values.
package mgr
