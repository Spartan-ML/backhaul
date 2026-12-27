package network

import "testing"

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
