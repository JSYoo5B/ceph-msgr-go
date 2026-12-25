package transport

import "github.com/JSYoo5B/ceph-msgr-go/message"

// messageAlignment is shared by every message frame and never modified.
var messageAlignment = [4]uint16{8, 8, 8, 4096}

// MessageFrame frames m as a msgr2 MESSAGE frame: its four segments
// (message.Message.Segments) with the header, front and middle 8-byte aligned
// and data page aligned.
func MessageFrame(m message.Message) Frame {
	return Frame{Tag: Message, Segments: m.Segments(), Alignment: messageAlignment[:]}
}

// DecodeMessage returns the message a MESSAGE frame carries
// (message.Decode); any other tag is message.ErrFrame.
func DecodeMessage(f Frame) (message.Message, error) {
	if f.Tag != Message {
		return message.Message{}, message.ErrFrame
	}
	return message.Decode(f.Segments)
}
