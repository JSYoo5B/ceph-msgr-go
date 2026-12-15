// Package transport implements Tentacle's msgr2.1 transport wire format: the
// banner, frames with their CRC and secure modes, and on-wire compression. It
// frames the segments of a message.Message and reads them back; the message
// codecs are in the protocol packages under internal/proto.
package transport
