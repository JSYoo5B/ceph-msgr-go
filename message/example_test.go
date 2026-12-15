package message_test

import (
	"errors"
	"fmt"
	"io"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// A valid header can accompany a truncated payload. For a message whose
// front should contain one string, check that layout separately.
func ExampleDecode() {
	segments := message.Message{Front: []byte{3, 0, 0, 0, 'a'}}.Segments()
	m, err := message.Decode(segments)
	if err != nil {
		fmt.Println(err)
		return
	}
	d := wire.NewDecoder(m.Front)
	name := d.String()
	if err := d.Done(); err != nil {
		fmt.Println("truncated string:", errors.Is(err, io.ErrUnexpectedEOF))
		return
	}
	fmt.Println(name)
	// Output:
	// truncated string: true
}
