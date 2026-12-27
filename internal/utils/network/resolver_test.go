package network

import "testing"

func TestResolveRemoteAddrPortOnly(t *testing.T) {
	port, address, err := ResolveRemoteAddr("443")
	if err != nil {
		t.Fatalf("ResolveRemoteAddr() error = %v", err)
	}
	if port != 443 || address != "127.0.0.1:443" {
		t.Fatalf("ResolveRemoteAddr() = (%d, %q), want (443, %q)", port, address, "127.0.0.1:443")
	}
}

func TestResolveRemoteAddrHostPort(t *testing.T) {
	for _, address := range []string{"127.0.0.1:8080", "localhost:8080", "example.net:8443"} {
		t.Run(address, func(t *testing.T) {
			port, resolved, err := ResolveRemoteAddr(address)
			if err != nil {
				t.Fatalf("ResolveRemoteAddr() error = %v", err)
			}
			if port == 0 || resolved != address {
				t.Fatalf("ResolveRemoteAddr() = (%d, %q), want a non-zero port and %q", port, resolved, address)
			}
		})
	}
}

func TestResolveRemoteAddrRejectsNonNumericPort(t *testing.T) {
	if _, _, err := ResolveRemoteAddr("example.net:https"); err == nil {
		t.Fatal("ResolveRemoteAddr() accepted a non-numeric port")
	}
}
