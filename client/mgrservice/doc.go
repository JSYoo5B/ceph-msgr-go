// Package mgrservice registers a CLIENT as a service daemon with the active
// MGR (MMgrOpen, MMgrUpdate, MMgrReport and MMgrClose) on a connection of
// its own, beside the client's ordinary MON and MGR sessions. Registration
// is opt-in through control.Options.EnableMgrService.
//
// The caller supplies metadata and status and remains a CLIENT throughout.
// A connection failure or active MGR change ends the registration handle.
// The caller decides whether to register again. Only synthetic tests cover
// the race between worker admission and control.Client.Close.
package mgrservice
