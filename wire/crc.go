package wire

import "hash/crc32"

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// CRC returns Ceph's crc32c of p continued from seed (ceph_crc32c): the
// Castagnoli polynomial without the final complement, with an explicit seed.
// Go's crc32.Update complements both ends, so CRC undoes both. msgr2 frame
// preambles use seed 0 and segments seed 0xffffffff.
func CRC(seed uint32, p []byte) uint32 { return ^crc32.Update(^seed, castagnoli, p) }
