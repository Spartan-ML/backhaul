package transport

import (
	"context"
	"net"
	"testing"
	"time"
)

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
