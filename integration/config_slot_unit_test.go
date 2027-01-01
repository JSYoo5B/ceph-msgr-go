package integration_test

import "testing"

func TestSoleSlotHeld(t *testing.T) {
	for _, size := range []int{1, 2} {
		calls := make(chan struct{}, size)
		if soleSlotHeld(calls) {
			t.Fatal("empty slot accepted")
		}
		calls <- struct{}{}
		if soleSlotHeld(calls) != (size == 1) {
			t.Fatalf("one call with capacity %d", size)
		}
	}
}
