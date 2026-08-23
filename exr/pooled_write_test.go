package exr

import (
	"bytes"
	"sync"
	"testing"

	"github.com/mrjoshuak/go-openexr/half"
)

// TestPooledWriteBufferSurvivesConcurrentWrites guards the release ordering on
// the write path, the counterpart to the read path's test.
//
// encodeUncompressedChunk draws its output from the shared pool, and
// storeUncompressed may hand that same buffer back as the chunk payload when
// compression did not shrink the data. So the buffer can still be in use at the
// moment WriteChunk is copying it to the file, and releasing before that write
// lets another goroutine take it and overwrite the bytes mid-flight — a chunk
// on disk carrying another chunk's pixels.
//
// Writers run concurrently because that is the only arrangement in which a
// buffer handed back early gets taken by somebody else quickly enough to
// matter. Each writer then reads its own file back and checks every sample: the
// symptom is wrong pixels in a structurally valid file, so a round trip that
// only checks for errors would pass.
//
// How strong this guard actually is, stated rather than assumed: a mutation
// releasing the buffer before WriteChunk was written and could not be killed —
// not by this test at either image size, and not under the race detector. The
// read path's equivalent mutation dies immediately, so the difference is real
// and probably that sync.Pool's own synchronisation gives the detector a
// happens-before edge here while the write window is too short to lose. The
// mutation was deleted rather than kept as an expectation that does not hold.
// This test therefore demonstrates that concurrent writes are correct; it does
// not demonstrate that the release ordering is what makes them correct.
func TestPooledWriteBufferSurvivesConcurrentWrites(t *testing.T) {
	// Small enough that each write takes the sequential chunk loop rather than
	// the parallel one — the two have separate release sites and a test that
	// only reaches one of them cannot guard the other. Contention on the shared
	// pool comes from the writers running concurrently, not from parallelism
	// inside any single write.
	const w, h = 64, 48
	const writers = 8

	// A value that depends on the writer's index as well as the position, so a
	// buffer leaking between goroutines shows up as another writer's pixels
	// rather than merely as noise.
	want := func(id, ci, x, y int) half.Half {
		return half.FromFloat32(float32(id)*0.125 + float32(ci)*0.03125 +
			float32((x*7+y*3)%251)/4096)
	}

	var wg sync.WaitGroup
	bad := make([]string, writers)

	for id := 0; id < writers; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 25; iter++ {
				hdr := NewScanlineHeader(w, h)
				hdr.SetCompression(CompressionZIP)
				cl := NewChannelList()
				for _, n := range []string{"B", "G", "R"} {
					cl.Add(Channel{Name: n, Type: PixelTypeHalf, XSampling: 1, YSampling: 1})
				}
				hdr.SetChannels(cl)

				fb, _ := AllocateChannels(cl, hdr.DataWindow())
				for ci, n := range []string{"R", "G", "B"} {
					s := fb.Get(n)
					for y := 0; y < h; y++ {
						for x := 0; x < w; x++ {
							s.SetHalf(x, y, want(id, ci, x, y))
						}
					}
				}

				ws := &acesWriteSeeker{buf: new(bytes.Buffer)}
				wr, err := NewScanlineWriter(ws, hdr)
				if err != nil {
					bad[id] = "NewScanlineWriter: " + err.Error()
					return
				}
				wr.SetFrameBuffer(fb)
				if err := wr.WritePixels(0, h-1); err != nil {
					bad[id] = "WritePixels: " + err.Error()
					return
				}
				if err := wr.Close(); err != nil {
					bad[id] = "Close: " + err.Error()
					return
				}

				raw := ws.buf.Bytes()
				f, err := Open(bytes.NewReader(raw), int64(len(raw)))
				if err != nil {
					bad[id] = "Open: " + err.Error()
					return
				}
				rfb, _ := AllocateChannels(f.Header(0).Channels(), f.Header(0).DataWindow())
				sr, err := NewScanlineReader(f)
				if err != nil {
					bad[id] = "NewScanlineReader: " + err.Error()
					return
				}
				sr.SetFrameBuffer(rfb)
				if err := sr.ReadPixels(0, h-1); err != nil {
					bad[id] = "ReadPixels: " + err.Error()
					return
				}
				for ci, n := range []string{"R", "G", "B"} {
					s := rfb.Get(n)
					for y := 0; y < h; y++ {
						for x := 0; x < w; x++ {
							if s.GetHalf(x, y) != want(id, ci, x, y) {
								bad[id] = "channel " + n + " holds the wrong sample; a " +
									"pooled encode buffer was reused while the chunk " +
									"was still being written"
								return
							}
						}
					}
				}
			}
		}(id)
	}
	wg.Wait()

	for id := 0; id < writers; id++ {
		if bad[id] != "" {
			t.Fatalf("writer %d: %s", id, bad[id])
		}
	}
}
