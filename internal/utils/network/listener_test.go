package network

import (
	"errors"
	"strings"
	"syscall"
	"testing"
)

type fakeRawConn struct {
	fd         uintptr
	controlErr error
}

func (c fakeRawConn) Control(fn func(uintptr)) error {
	if c.controlErr != nil {
		return c.controlErr
	}
	fn(c.fd)
	return nil
}

func (c fakeRawConn) Read(func(uintptr) bool) error {
	return errors.New("unused RawConn.Read")
}

func (c fakeRawConn) Write(func(uintptr) bool) error {
	return errors.New("unused RawConn.Write")
}

func TestSetSocketOptionReturnsCallbackErrors(t *testing.T) {
	err := setSocketOption(fakeRawConn{fd: 0}, "invalid test option", -1, -1, 1)
	if err == nil {
		t.Fatal("socket option callback error was not propagated")
	}
	if !strings.Contains(err.Error(), "invalid test option") {
		t.Fatalf("error = %v, want option name", err)
	}
}

func TestSetSocketOptionReturnsRawControlErrors(t *testing.T) {
	controlErr := errors.New("raw control failed")
	err := setSocketOption(fakeRawConn{controlErr: controlErr}, "SO_SNDBUF", syscall.SOL_SOCKET, syscall.SO_SNDBUF, 1)
	if !errors.Is(err, controlErr) {
		t.Fatalf("error = %v, want wrapped control error %v", err, controlErr)
	}
}
