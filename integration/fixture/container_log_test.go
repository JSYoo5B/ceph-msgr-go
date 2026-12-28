package main

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

type containerLogFake struct {
	io.Reader
	closed   int
	closeErr error
}

func (f *containerLogFake) Close() error {
	f.closed++
	return f.closeErr
}

func containerLogFrom(f *containerLogFake) containerLogOpener {
	return func(context.Context) (io.ReadCloser, error) { return f, nil }
}

func TestContainerLogIsCompleteOrRefused(t *testing.T) {
	f := &containerLogFake{Reader: strings.NewReader("12345")}
	data, err := readCompleteContainerLog(context.Background(), containerLogFrom(f), 5)
	if err != nil || string(data) != "12345" || f.closed != 1 {
		t.Fatal("log at its bound was not returned whole", string(data), err, f.closed)
	}
	f = &containerLogFake{Reader: strings.NewReader("123456")}
	if data, err := readCompleteContainerLog(context.Background(), containerLogFrom(f), 5); !errors.Is(err, errContainerLogExceedsBound) || data != nil || f.closed != 1 {
		t.Fatal("truncated log was accepted as complete", string(data), err)
	}
	cause := errors.New("close failed")
	f = &containerLogFake{Reader: strings.NewReader("1"), closeErr: cause}
	if _, err := readCompleteContainerLog(context.Background(), containerLogFrom(f), 5); !errors.Is(err, cause) {
		t.Fatal("close failure was dropped", err)
	}
	open := func(context.Context) (io.ReadCloser, error) { return nil, cause }
	if _, err := readCompleteContainerLog(context.Background(), open, 5); !errors.Is(err, cause) {
		t.Fatal("open failure was dropped", err)
	}
	empty := &containerLogFake{Reader: strings.NewReader("")}
	if _, err := readCompleteContainerLog(context.Background(), containerLogFrom(empty), 0); err == nil || empty.closed != 0 {
		t.Fatal("unbounded read accepted")
	}
}

// blockingLog blocks reads until it is closed.
type blockingLog struct{ done chan struct{} }

func (b *blockingLog) Read([]byte) (int, error) { <-b.done; return 0, io.ErrClosedPipe }
func (b *blockingLog) Close() error {
	select {
	case <-b.done:
	default:
		close(b.done)
	}
	return nil
}

func TestContainerLogClosesStreamWhenContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	stream := &blockingLog{done: make(chan struct{})}
	result := make(chan error, 1)
	go func() {
		_, err := readCompleteContainerLog(ctx, func(context.Context) (io.ReadCloser, error) { return stream, nil }, 5)
		result <- err
	}()
	cancel()
	if err := <-result; err == nil {
		t.Fatal("canceled collection returned a complete log")
	}
}

func TestContainerLogKeepsReadErrorDeliveredWithData(t *testing.T) {
	// Each scan reads exactly the five bytes that come with the error.
	for name, scan := range map[string]func(io.Reader) error{
		"ReadFull": func(r io.Reader) error { _, err := io.ReadFull(r, make([]byte, 5)); return err },
		"CopyN":    func(r io.Reader) error { _, err := io.CopyN(io.Discard, r, 5); return err },
	} {
		stream := func() *containerLogFake {
			return &containerLogFake{Reader: iotest.DataErrReader(io.MultiReader(strings.NewReader("12345"), &failOnceReader{err: io.ErrUnexpectedEOF}))}
		}
		// The log ends at its bound.
		if err := scanContainerLog(t.Context(), containerLogFrom(stream()), 5, scan); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Error(name, "dropped the error at the bound", err)
		}
		// The next read reports it.
		err := withContainerLog(t.Context(), containerLogFrom(stream()), func(r io.Reader) error {
			if err := scan(r); err != nil {
				t.Error(name, "exact read", err)
			}
			_, err := r.Read(make([]byte, 1))
			return err
		})
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Error(name, "dropped the error before the next read", err)
		}
	}
}
