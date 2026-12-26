package transport

import (
	"bufio"
	"sync"
)

// readAhead is what a buffered Reader keeps for its connection's lifetime. It
// covers a 4 KiB object reply with its header, or a run of small frames. Four
// times as much gained little more in complete requests.
const readAhead = 8 << 10

// Buffer lets the reader take more from the stream than the current frame
// needs, so one read can deliver a whole small frame and the ones behind it.
// Call it once, after the handshake, when nothing else reads the stream.
// The rest of a segment larger than the buffer still arrives directly in the
// segment's own storage.
func (r *Reader) Buffer() {
	r.input = bufio.NewReaderSize(r.input, readAhead)
}

// maxJoined bounds the bytes held for one write. The storage is borrowed only
// while frames are held, so an idle connection retains none of it.
const maxJoined = 16 << 10

// maxFrameOverhead covers what either mode adds to a frame's logical size:
// preamble, checksums, epilogue, padding and authentication tags.
const maxFrameOverhead = 256

var joinStorage = sync.Pool{New: func() any { return new([maxJoined]byte) }}

// joinedFrames collects encoded frames for one write.
type joinedFrames struct {
	storage *[maxJoined]byte // nil while nothing is held
	size    int
	active  bool // the frame being encoded goes to storage
}

// next returns the following n bytes of storage. CanHold covers the space.
func (j *joinedFrames) next(n int) []byte {
	return j.storage[j.size : j.size+n : j.size+n]
}

func (j *joinedFrames) release() {
	if j.storage != nil {
		joinStorage.Put(j.storage)
	}
	*j = joinedFrames{}
}

// CanHold reports whether a frame of size logical bytes fits behind the frames
// already held.
func (w *Writer) CanHold(size uint64) bool {
	free := uint64(maxJoined - w.joined.size)
	return free >= maxFrameOverhead && size <= free-maxFrameOverhead
}

// Hold encodes f behind the frames already held without writing anything. The
// caller must have checked CanHold and must call Flush before it blocks for
// more work. The segments are not used after Hold returns. A failure leaves
// the frames held earlier intact.
func (w *Writer) Hold(f Frame) error {
	if w.err != nil {
		return w.err
	}
	segs, err := w.prepare(f)
	if err != nil {
		return err
	}
	if w.joined.storage == nil {
		w.joined.storage = joinStorage.Get().(*[maxJoined]byte)
	}
	w.joined.active = true
	out, err := w.encode(segs)
	w.joined.active = false
	if err != nil {
		w.err = err // A consumed nonce cannot be rolled back.
		return err
	}
	w.joined.size += len(out)
	return nil
}

// Flush writes the held frames with one call. Without held frames it does
// nothing. A failure leaves every held frame uncertain and ends the stream.
func (w *Writer) Flush() error {
	if w.joined.storage == nil {
		return nil
	}
	err := WriteFull(w.output, w.joined.storage[:w.joined.size])
	w.joined.release()
	if err != nil {
		w.err = err
	}
	return err
}

// Abort ends the stream with err and drops the held frames unwritten.
func (w *Writer) Abort(err error) {
	w.joined.release()
	if w.err == nil {
		w.err = err
	}
}
