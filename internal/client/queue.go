package client

// MaxQueueItems bounds undelivered stream batches independently of bytes.
const MaxQueueItems = 64

// Queue is a FIFO protected by its stream's lock. One node per item avoids
// retaining uncharged backing arrays after large decoded maps are drained.
type Queue[T any] struct {
	head, tail *QueueNode[T]
	count      int
	bytes      uint64
	changed    chan struct{}
}

// QueueNode is the fixed storage a stream must include in its estimate.
type QueueNode[T any] struct {
	next  *QueueNode[T]
	value T
	bytes uint64
}

// Len reports the number of undelivered items.
func (q *Queue[T]) Len() int { return q.count }

// Bytes reports the sum of the undelivered items' charges.
func (q *Queue[T]) Bytes() uint64 { return q.bytes }

// Fits checks a strict budget, including the first item. Backoffs need
// this check before changing the active set or admitting an event.
func (q *Queue[T]) Fits(size, limit uint64) bool {
	return q.count < MaxQueueItems && q.bytes <= limit && size <= limit-q.bytes
}

// Offer lets one frame-admitted item stand alone even above the estimate.
// Until it drains, the strict check refuses every subsequent item.
func (q *Queue[T]) Offer(value T, size, limit uint64) bool {
	if q.count != 0 && !q.Fits(size, limit) {
		return false
	}
	q.Push(value, size)
	return true
}

// Push commits an item after admission under the same lock.
func (q *Queue[T]) Push(value T, size uint64) {
	n := &QueueNode[T]{value: value, bytes: size}
	if q.tail == nil {
		q.head = n
	} else {
		q.tail.next = n
	}
	q.tail = n
	q.count++
	q.bytes += size
	q.Wake()
}

// Wake releases all current waiters on publication or termination.
func (q *Queue[T]) Wake() {
	if q.changed != nil {
		close(q.changed)
		q.changed = nil
	}
}

// Poll transfers the oldest item before reporting a terminal error. Only
// a live wait on an empty queue needs a notification channel.
func (q *Queue[T]) Poll(terminal error) (T, bool, <-chan struct{}, error) {
	if n := q.head; n != nil {
		q.head = n.next
		if q.head == nil {
			q.tail = nil
		}
		q.count--
		q.bytes -= n.bytes
		return n.value, true, nil, nil
	}
	if terminal == nil && q.changed == nil {
		q.changed = make(chan struct{})
	}
	var zero T
	return zero, false, q.changed, terminal
}
