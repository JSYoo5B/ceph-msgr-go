// Command providercap runs one ceph-testcontainers-go capture.Start session
// for the msgrcap live recipe. It is development-only and a separate module,
// so that neither the product module nor the msgrcap analyzer depends on the
// capture provider.
//
//	providercap -container ID -network NET -interface eth0 -filter EXPR \
//	        -image IMAGE@sha256:DIGEST -output seg.pcap -report seg.report.json -ready seg.ready
//
// It starts the capture on the given running container, writes the -ready
// file once capture.Start has returned (tcpdump listens), waits for SIGTERM or
// SIGINT, then calls Session.Stop and writes the capture.Report as JSON with
// Output reduced to its base name. It exits nonzero when Start or Stop
// returned an error; the report is written in both cases. A session is bound
// to the container generation it joined, so a restarted target needs a new
// providercap run: one run is one capture segment.
package main
