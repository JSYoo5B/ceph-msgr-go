package policy

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestNativeEncoderFeatureMasks(t *testing.T) {
	data, err := os.ReadFile("../../tools/native_features.h")
	if err != nil {
		t.Fatal(err)
	}
	supported, _ := handshakeFeatures(4, nil)
	// Offline vectors predate the CRUSH_V2 admission bit. Early request-only
	// v8 vectors also predate HASHPSPOOL admission.
	base := supported &^ (1 << 36)
	for name, mask := range map[string]uint64{
		"OSDFeatures":                   base,
		"replicatedPGV8Features":        base | (replicatedPGV8Features &^ (1 << 30)),
		"replicatedPGReplyV8Features":   base | replicatedPGReplyV8Features,
		"replicatedPGRequestV9Features": base | replicatedPGRequestV9Features,
	} {
		var bits []string
		for i := 0; i < 64; i++ {
			if mask>>i&1 != 0 {
				bits = append(bits, fmt.Sprint(i))
			}
		}
		want := fmt.Sprintf("// Bits %s\nconstexpr std::uint64_t %s = 0x%016xULL;", strings.Join(bits, ", "), name, mask)
		if !strings.Contains(string(data), want) {
			t.Error(want)
		}
	}
}
