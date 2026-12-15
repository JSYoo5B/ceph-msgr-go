// Package mgrservice registers a CLIENT as a service daemon with the active
// MGR (MMgrOpen, MMgrUpdate, MMgrReport and MMgrClose) on a connection of
// its own, beside the client's ordinary MON and MGR sessions. Registration
// is opt-in through control.Options.EnableMgrService.
package mgrservice
