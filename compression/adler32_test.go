package compression

import (
	"hash/adler32"
	"math/rand"
	"testing"
)

// TestAdler32FastMatchesTheStandardLibrary is the control that makes the
// optimisation admissible at all.
//
// A checksum that is faster and different is not an optimisation, it is a
// corruption detector that reports corruption on good data — and the first
// version of adler32Fast was exactly that: internally consistent, stable across
// runs, and wrong in the high sixteen bits because the lane weights were wrong.
// Nothing inside this package could have noticed. The standard library is the
// only thing here that knows the answer.
//
// The lengths are chosen around the places the implementation changes shape:
// the four-byte lane stride, the 5552-byte block boundary where the modular
// reduction happens, and either side of both.
func TestAdler32FastMatchesTheStandardLibrary(t *testing.T) {
	lengths := []int{
		0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 17,
		5551, 5552, 5553, 11103, 11104, 11105,
		65535, 65536, 1 << 20,
	}
	for _, n := range lengths {
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte(i*31 + 7)
		}
		if got, want := adler32Fast(buf), adler32.Checksum(buf); got != want {
			t.Errorf("length %d: adler32Fast = %08x, standard library = %08x",
				n, got, want)
		}
	}
}

// TestAdler32FastOnRandomData covers content the patterned fixtures above
// cannot: all-zero runs, all-0xFF runs and random bytes, at lengths that are
// not multiples of anything.
//
// The seed is fixed so a failure is reproducible. A random test that cannot be
// re-run is a random test that reports a bug nobody can find again.
func TestAdler32FastOnRandomData(t *testing.T) {
	rng := rand.New(rand.NewSource(20260823))
	for iter := 0; iter < 200; iter++ {
		n := rng.Intn(20000)
		buf := make([]byte, n)
		switch iter % 4 {
		case 0: // zeros, the worst case for a sum-based checksum
		case 1:
			for i := range buf {
				buf[i] = 0xFF
			}
		default:
			rng.Read(buf)
		}
		if got, want := adler32Fast(buf), adler32.Checksum(buf); got != want {
			t.Fatalf("iteration %d, length %d: got %08x want %08x", iter, n, got, want)
		}
	}
}

func BenchmarkAdler32Fast(b *testing.B) {
	buf := make([]byte, 1024*1024*3*2)
	for i := range buf {
		buf[i] = byte(i * 7)
	}
	b.SetBytes(int64(len(buf)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		adler32Fast(buf)
	}
}

func BenchmarkAdler32Std(b *testing.B) {
	buf := make([]byte, 1024*1024*3*2)
	for i := range buf {
		buf[i] = byte(i * 7)
	}
	b.SetBytes(int64(len(buf)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		adler32.Checksum(buf)
	}
}
