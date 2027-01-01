package integration_test

import (
	"encoding/hex"
	"testing"
)

// The native drivers return ordered exec results. Keep the positions here,
// including the distinct inputs of repeated methods on the same object.
// Base and write share the first six calls.
const (
	rbdExecID = iota
	rbdExecHeadSize
	rbdExecSnapSize
	rbdExecPrefix
	rbdExecFeatures
	rbdExecSnapContext
	rbdBaseExecSnapName
	rbdBaseExecSnapshot
	rbdBaseExecCount
)

const (
	rbdWriteExecMetadata = rbdExecSnapContext + 1 + iota
	rbdWriteExecLock
	rbdWriteExecCount
)

const (
	rbdLockExecID = iota
	rbdLockExecSize
	rbdLockExecPrefix
	rbdLockExecFeatures
	rbdLockExecSnapContext
	rbdLockExecHeaderLock
	rbdLockExecMapLock
	rbdLockExecMapLoad
)

const (
	rbdCloneExecID = iota
	rbdCloneExecSize
	_ // get_features
	_ // get_flags
	rbdCloneExecSnapContext
	_ // lock.get_info
	rbdCloneExecParent
	rbdCloneExecOverlap
	rbdCloneExecLegacyParent
	rbdCloneExecPrefix
	rbdCloneExecOpFeatures
)

const (
	rbdCloneSnapExecSnapshot = iota
	rbdCloneSnapExecOverlap
	_ // get_flags
	_ // get_protection_status
	rbdCloneSnapExecLegacyParent
)

const (
	rbdParentExecID = iota
	rbdParentExecPrefix
)

const (
	rbdJournalExecOrder = iota
	rbdJournalExecSplay
	rbdJournalExecPool
	rbdJournalExecMinimum
	rbdJournalExecActive
	rbdJournalExecClients
	rbdJournalExecImage
	rbdJournalExecGo
	rbdJournalExecOracle
	rbdJournalExecNextTag
	rbdJournalExecTags
	rbdJournalExecCount
)

func checkRBDNativeCall(t *testing.T, label string, native nativeRBDWriteClassCall, object, class, method string, input, output []byte) {
	t.Helper()
	if native.Object != object || native.Class != class || native.Method != method || native.InputHex != hex.EncodeToString(input) || native.Code != 0 || native.OutputHex != hex.EncodeToString(output) {
		t.Fatalf("%s: Go CALL %s.%s differs from native librados exec: native=%+v go_input=%x go_output=%x", label, class, method, native, input, output)
	}
}
