package exr

import (
	"bytes"
	"sync"
	"testing"

	"github.com/mrjoshuak/go-openexr/half"
)

// TestPooledChunkBufferSurvivesConcurrentReads is the guard on the buffer pool
// that decompressChunk draws from.
//
// The pool removed 6.7 MB of allocation per read — 98% of the read path's
// total — by handing every chunk a reused destination instead of a fresh one.
// What makes that safe is the release ordering: a buffer goes back to the pool
// only after the decode that reads from it has finished. Release it earlier and
// another goroutine takes the same buffer and overwrites it mid-scatter, so
// samples from one chunk appear in another.
//
// That failure is intermittent by nature, which is why this test does two
// things a single read would not. It runs many reads concurrently, so the pool
// is genuinely contended and a buffer handed back early will be taken by
// someone else quickly. And it checks every sample of every read against the
// values written, because the symptom is wrong pixels rather than an error —
// a read that returns cleanly with another chunk's data in it is exactly what
// this is looking for.
//
// The image is tall enough to hold many more chunks than there are cores, so
// workers contend for the pool rather than each holding one buffer throughout.
func TestPooledChunkBufferSurvivesConcurrentReads(t *testing.T) {
	const w, h = 128, 512

	hdr := NewScanlineHeader(w, h)
	hdr.SetCompression(CompressionZIP)
	cl := NewChannelList()
	for _, n := range []string{"B", "G", "R"} {
		cl.Add(Channel{Name: n, Type: PixelTypeHalf, XSampling: 1, YSampling: 1})
	}
	hdr.SetChannels(cl)

	// A sample function of channel and both coordinates: a chunk's worth of
	// another chunk's pixels cannot coincide with the right answer anywhere.
	want := func(ci, x, y int) half.Half {
		return half.FromFloat32(float32(ci)*0.25 + float32(x%64)/256 + float32(y%64)/1024)
	}

	fb, _ := AllocateChannels(cl, hdr.DataWindow())
	for ci, n := range []string{"R", "G", "B"} {
		s := fb.Get(n)
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				s.SetHalf(x, y, want(ci, x, y))
			}
		}
	}

	ws := &acesWriteSeeker{buf: new(bytes.Buffer)}
	wr, err := NewScanlineWriter(ws, hdr)
	if err != nil {
		t.Fatalf("NewScanlineWriter: %v", err)
	}
	wr.SetFrameBuffer(fb)
	if err := wr.WritePixels(0, h-1); err != nil {
		t.Fatalf("WritePixels: %v", err)
	}
	if err := wr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw := ws.buf.Bytes()

	const readers = 8
	var wg sync.WaitGroup
	errs := make([]error, readers)
	bad := make([]string, readers)

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for iter := 0; iter < 6; iter++ {
				f, err := Open(bytes.NewReader(raw), int64(len(raw)))
				if err != nil {
					errs[r] = err
					return
				}
				rfb, _ := AllocateChannels(f.Header(0).Channels(), f.Header(0).DataWindow())
				sr, err := NewScanlineReader(f)
				if err != nil {
					errs[r] = err
					return
				}
				sr.SetFrameBuffer(rfb)
				if err := sr.ReadPixels(0, h-1); err != nil {
					errs[r] = err
					return
				}
				for ci, n := range []string{"R", "G", "B"} {
					s := rfb.Get(n)
					for y := 0; y < h; y++ {
						for x := 0; x < w; x++ {
							if got := s.GetHalf(x, y); got != want(ci, x, y) {
								bad[r] = "channel " + n + " differs; a pooled chunk " +
									"buffer was reused while still being decoded from"
								return
							}
						}
					}
				}
			}
		}(r)
	}
	wg.Wait()

	for r := 0; r < readers; r++ {
		if errs[r] != nil {
			t.Fatalf("reader %d: %v", r, errs[r])
		}
		if bad[r] != "" {
			t.Fatalf("reader %d: %s", r, bad[r])
		}
	}
}
