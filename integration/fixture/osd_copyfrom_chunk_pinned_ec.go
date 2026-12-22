package main

// saveMetadata collects the public receipts of the pinned
// chunk-mutation tests,
// the erasure-coded destination widths and the erasure-coded
// source and destination-loss tests when they exist.
var _ = collectDiagnosticFiles(
	"osd-copyfrom-chunk-pinned-omap-edit-results.json",
	"osd-copyfrom-chunk-pinned-source-removal-results.json",
	"osd-erasure-copyfrom-chunk-loss-results.json",
	"osd-erasure-copyfrom-chunks-k3m1-results.json",
	"osd-erasure-copyfrom-chunks-k4m2-results.json",
	"osd-erasure-copyfrom-source-chunks-results.json",
)
