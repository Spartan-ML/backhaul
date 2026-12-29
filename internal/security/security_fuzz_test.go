package security

import "testing"

func FuzzTokenMatches(f *testing.F) {
	f.Add("0123456789abcdef0123456789abcdef", "0123456789abcdef0123456789abcdef")
	f.Add("short", "short")
	f.Add("0123456789abcdef0123456789abcdef", "wrong")
	f.Add("", "")

	f.Fuzz(func(t *testing.T, expected, received string) {
		if len(expected) > 4096 || len(received) > 4096 {
			t.Skip()
		}
		want := len(expected) >= MinimumTokenLength && expected == received
		if got := TokenMatches(expected, received); got != want {
			t.Fatalf("TokenMatches(%q, %q) = %v, want %v", expected, received, got, want)
		}
		if got := BearerTokenMatches(expected, "Bearer "+received); got != want {
			t.Fatalf("BearerTokenMatches(%q, %q) = %v, want %v", expected, received, got, want)
		}
	})
}

func FuzzBearerTokenMatchesHeader(f *testing.F) {
	f.Add("0123456789abcdef0123456789abcdef", "Bearer 0123456789abcdef0123456789abcdef")
	f.Add("0123456789abcdef0123456789abcdef", "Basic 0123456789abcdef0123456789abcdef")
	f.Add("short", "Bearer short")
	f.Add("", "")

	f.Fuzz(func(t *testing.T, expected, header string) {
		if len(expected) > 4096 || len(header) > 4096 {
			t.Skip()
		}
		got := BearerTokenMatches(expected, header)
		want := len(expected) >= MinimumTokenLength && header == "Bearer "+expected
		if got != want {
			t.Fatalf("BearerTokenMatches(%q, %q) = %v, want %v", expected, header, got, want)
		}
	})
}
