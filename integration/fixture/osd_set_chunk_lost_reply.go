package main

// saveMetadata (diagnostics.go) collects the public receipt that
// TestCephManifestSetChunkLostReplyIntegration writes into the control
// directory: the withheld SET_CHUNK reply's gate state, submission identity
// and the native source and target observations.
var _ = collectDiagnosticFiles("osd-set-chunk-lost-reply.json")
