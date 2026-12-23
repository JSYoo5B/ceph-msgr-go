package main

func stageU64XattrOracle(project, out string, p profile) error {
	return stageNativeOracle(project, out, p.image, p.u64XattrOracle, "U64 xattr", "osd_u64_xattr_oracle", "u64-xattr-oracle-provenance.json")
}

// saveMetadata collects these public receipts of this
// file's controls when they exist.
var _ = collectDiagnosticFiles(
	"u64-xattr-oracle-provenance.json",
)
