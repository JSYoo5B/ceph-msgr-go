package main

// saveMetadata collects the public receipts of the
// erasure-coded snapshot-source and EC-to-EC copy tests
// (the OSD erasure COPY_FROM snapshots tests), the destination
// losses on the k=3,m=1 and k=4,m=2 widths
// (the OSD erasure COPY_FROM sources tests) and the replicated
// pre-commit loss (the OSD COPY_FROM precommit tests) when they
// exist.
var _ = collectDiagnosticFiles(
	"osd-copyfrom-precommit-loss-results.json",
	"osd-erasure-copyfrom-chunk-loss-k3m1-results.json",
	"osd-erasure-copyfrom-chunk-loss-k4m2-results.json",
	"osd-erasure-copyfrom-erasure-to-erasure-results.json",
	"osd-erasure-copyfrom-snapshot-source-results.json",
)
