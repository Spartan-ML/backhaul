package utils

import "testing"

func FuzzValidateBinaryString(f *testing.F) {
	f.Add("")
	f.Add("backhaul")
	f.Add(string(make([]byte, maxBinaryStringLength)))
	f.Add(string(make([]byte, maxBinaryStringLength+1)))

	f.Fuzz(func(t *testing.T, message string) {
		err := validateBinaryString(message)
		if len(message) > maxBinaryStringLength && err == nil {
			t.Fatalf("accepted %d-byte message above maximum %d", len(message), maxBinaryStringLength)
		}
		if len(message) <= maxBinaryStringLength && err != nil {
			t.Fatalf("rejected %d-byte message within maximum: %v", len(message), err)
		}
	})
}
