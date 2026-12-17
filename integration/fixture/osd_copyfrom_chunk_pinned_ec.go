package main

// saveMetadata collects the public receipts of the pinned
// chunk-mutation tests (the OSD COPY_FROM multichunk mutations tests),
// the erasure-coded destination widths
// (the OSD erasure COPY_FROM chunks tests) and the erasure-coded
// source and destination-loss tests
// (the OSD erasure COPY_FROM sources tests) when they exist.
var _ = collectDiagnosticFiles(
	"osd-copyfrom-chunk-pinned-omap-edit-results.json",
	"osd-copyfrom-chunk-pinned-source-removal-results.json",
	"osd-erasure-copyfrom-chunk-loss-results.json",
	"osd-erasure-copyfrom-chunks-k3m1-results.json",
	"osd-erasure-copyfrom-chunks-k4m2-results.json",
	"osd-erasure-copyfrom-source-chunks-results.json",
)
