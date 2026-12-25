package main

// The OSD load test runs only on a fixture whose row sets osd_load, the
// multiplier of its operation counts. The test itself refuses a value out of
// its bounds, so the fixture forwards the input without reading it.
var _ = defineInput("osd_load", "")

// The load test writes its measurements here. They hold no key, address or
// object data.
var _ = collectDiagnosticFiles("osd-load-results.json")
