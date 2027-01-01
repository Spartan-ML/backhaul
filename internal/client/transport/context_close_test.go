package transport

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"
)

type contextStopTestCloser struct {
	once   sync.Once
	closed chan struct{}
}

func (c *contextStopTestCloser) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func TestCloseWhenContextDoneCanBeStopped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	closer := &contextStopTestCloser{closed: make(chan struct{})}
	stop := closeWhenContextDone(ctx, closer)
	if stop == nil {
		t.Fatal("closeWhenContextDone returned a nil stop function")
	}
	if !stop() {
		t.Fatal("callback could not be stopped before context cancellation")
	}
	cancel()
	select {
	case <-closer.closed:
		t.Fatal("stopped callback closed the connection")
	default:
	}
}

func TestCloseWhenContextDoneUnblocksControlReader(t *testing.T) {
	reader, writer := net.Pipe()
	defer writer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	closeWhenContextDone(ctx, reader)

	readDone := make(chan error, 1)
	go func() {
		_, err := reader.Read(make([]byte, 1))
		readDone <- err
	}()

	cancel()
	select {
	case err := <-readDone:
		if err == nil {
			t.Fatal("blocked control reader returned without a close error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("context cancellation did not unblock the control reader")
	}
}
