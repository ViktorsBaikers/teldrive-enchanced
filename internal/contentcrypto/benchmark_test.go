package contentcrypto

import "testing"

func BenchmarkNewCipherCached(b *testing.B) {
	if _, err := NewCipher("benchmark-password", "benchmark-salt"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := NewCipher("benchmark-password", "benchmark-salt"); err != nil {
			b.Fatal(err)
		}
	}
}
