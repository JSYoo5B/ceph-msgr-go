package main

// The test container joins the OSDs' cluster bridge as well as their public
// one. Every OSD is on both, so its public messenger answers a client on
// either source address. The host relay would hide those addresses, so the
// test runs in the container.
var capOSDClientNetworks = defineCapability("osd-client-networks",
	"give the three OSDs a separate cluster network and attach the test container to both networks, so that a client can reach OSDs from two source addresses",
	"OSD=1 OSD_REPLICAS=3 MAPPED_IPV6=0 RUNTIME=container", nil)
