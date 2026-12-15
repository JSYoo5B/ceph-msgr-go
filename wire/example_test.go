package wire_test

import (
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// A zero after a failed read can look like a valid field. Check Done before
// using any decoded values, even when the last field fits in the input.
func ExampleDecoder_Done() {
	// The length claims nine bytes, exceeding the eight-byte budget.
	d := wire.NewDecoderLimit([]byte{9, 0, 0, 0, 42}, 8)
	value := d.Bytes()
	first := d.Err()
	tag := d.U8()
	if err := d.Done(); err != nil {
		fmt.Println(errors.Is(err, wire.ErrLimit), err == first)
		fmt.Println(tag, d.Remaining()) // The failed decoder never read 42.
		return
	}
	fmt.Printf("payload %x tag %d\n", value, tag)
	// Output:
	// true true
	// 0 1
}
