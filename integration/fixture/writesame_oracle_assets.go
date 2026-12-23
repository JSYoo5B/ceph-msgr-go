package main

func stageWriteSameOracle(project, out string, p profile) error {
	return stageNativeOracle(project, out, p.image, p.writeSameOracle, "WRITESAME", "osd_writesame_oracle", "writesame-oracle-provenance.json")
}

// saveMetadata collects these public receipts of this
// file's controls when they exist.
var _ = collectDiagnosticFiles(
	"writesame-oracle-provenance.json",
)
