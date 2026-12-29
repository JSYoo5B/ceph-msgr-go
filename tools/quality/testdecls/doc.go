// Command testdecls prints the top-level function declarations of the test
// files that the Go build context selects for each given package directory.
//
// From tools/quality, testdecls -evidence [area] lists the tests indexed by
// SPEC.md area across build targets. These references carry no run results.
package main
