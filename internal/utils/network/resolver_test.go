package network

import (
	"context"
	"errors"
	"net"
	"testing"
)

func TestResolveRemoteAddr(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		wantPort int
		wantAddr string
		wantErr  bool
	}{
		{name: "port only", input: "443", wantPort: 443, wantAddr: "127.0.0.1:443"},
		{name: "hostname", input: "example.com:8443", wantPort: 8443, wantAddr: "example.com:8443"},
		{name: "IPv4", input: "192.0.2.10:53", wantPort: 53, wantAddr: "192.0.2.10:53"},
		{name: "IPv6", input: "[2001:db8::10]:443", wantPort: 443, wantAddr: "[2001:db8::10]:443"},
		{name: "IPv6 zone", input: "[fe80::1%eth0]:443", wantPort: 443, wantAddr: "[fe80::1%eth0]:443"},
		{name: "port zero", input: "0", wantErr: true},
		{name: "port too large", input: "65536", wantErr: true},
		{name: "unbracketed IPv6", input: "2001:db8::10:443", wantErr: true},
		{name: "missing port", input: "example.com:", wantErr: true},
		{name: "empty", input: "", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			port, addr, err := ResolveRemoteAddr(test.input)
			if (err != nil) != test.wantErr {
				t.Fatalf("ResolveRemoteAddr(%q) error = %v, wantErr %v", test.input, err, test.wantErr)
			}
			if test.wantErr {
				return
			}
			if port != test.wantPort || addr != test.wantAddr {
				t.Fatalf("ResolveRemoteAddr(%q) = (%d, %q), want (%d, %q)", test.input, port, addr, test.wantPort, test.wantAddr)
			}
		})
	}
}

func TestResolveUDPAddrContextParsesIPLiteral(t *testing.T) {
	addr, err := ResolveUDPAddrContext(context.Background(), "[2001:db8::10]:443")
	if err != nil {
		t.Fatalf("ResolveUDPAddrContext: %v", err)
	}
	if addr.Port != 443 || !addr.IP.Equal(net.ParseIP("2001:db8::10")) {
		t.Fatalf("resolved UDP address = %v, want [2001:db8::10]:443", addr)
	}
}

func TestResolveUDPAddrContextHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := ResolveUDPAddrContext(ctx, "example.invalid:443")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ResolveUDPAddrContext error = %v, want context.Canceled", err)
	}
}

func TestResolveUDPAddrContextRejectsInvalidAddress(t *testing.T) {
	for _, address := range []string{"", ":443", "example.com", "example.com:0", "example.com:65536"} {
		if _, err := ResolveUDPAddrContext(context.Background(), address); err == nil {
			t.Errorf("ResolveUDPAddrContext(%q) unexpectedly succeeded", address)
		}
	}
}


func TestUDPAddrCandidatesPreserveResolverOrder(t *testing.T) {
	resolved := []net.IPAddr{
		{IP: net.ParseIP("192.0.2.10")},
		{IP: net.ParseIP("2001:db8::10")},
		{IP: nil},
		{IP: net.ParseIP("192.0.2.10")},
	}
	got := udpAddrCandidatesFromIPs(resolved, 443)
	if len(got) != 2 {
		t.Fatalf("candidate count = %d, want 2: %#v", len(got), got)
	}
	if !got[0].IP.Equal(net.ParseIP("192.0.2.10")) || !got[1].IP.Equal(net.ParseIP("2001:db8::10")) {
		t.Fatalf("candidate order = %v, want IPv4 then IPv6 resolver order", got)
	}
	if got[0].Port != 443 || got[1].Port != 443 {
		t.Fatalf("candidate ports = %d, %d; want 443", got[0].Port, got[1].Port)
	}
}
