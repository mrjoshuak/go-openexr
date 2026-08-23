package exr

import "testing"

// BenchmarkParallelCoordinationOnly measures what ParallelForWithError costs
// when the work it distributes is nothing at all.
//
// This is the control for the claim that per-chunk goroutine scheduling
// dominates a read. A 1024-row ZIP part is 64 chunks, so 64 is the count here;
// if coordinating 64 items costs microseconds while the read costs
// milliseconds, scheduling is not where the time goes, whatever a CPU profile's
// park-and-wake samples suggest — those are the workers waiting at the end of
// an unbalanced batch, not the cost of dispatching.
func BenchmarkParallelCoordinationOnly(b *testing.B) {
	const n = 64
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = ParallelForWithError(n, func(int) error { return nil })
	}
}
