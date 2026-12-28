package network

import (
	"net"
	"testing"
)

func FuzzResolveRemoteAddr(f *testing.F) {
	for _, seed := range []string{"443", "127.0.0.1:443", "[::1]:443", "example.test:65535", "", "bad:port", "99999", "2001:db8::1"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		port, address, err := ResolveRemoteAddr(input)
		if err != nil {
			return
		}
		if port < 1 || port > 65535 {
			t.Fatalf("successful parse returned invalid port %d", port)
		}
		host, portText, splitErr := net.SplitHostPort(address)
		if splitErr != nil || host == "" || portText == "" {
			t.Fatalf("successful parse returned invalid address %q: %v", address, splitErr)
		}
	})
}

func BenchmarkResolveRemoteAddr(b *testing.B) {
	for i := 0; i < b.N; i++ {
		if _, _, err := ResolveRemoteAddr("tunnel.example.test:443"); err != nil {
			b.Fatal(err)
		}
	}
}
