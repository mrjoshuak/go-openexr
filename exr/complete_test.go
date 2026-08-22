package exr

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// TestIsCompleteDistinguishesWrittenFromReadable is the point of the API.
//
// libOpenEXR's isComplete() answers "did the writer finish?". This package
// rebuilds a damaged offset table at open time, so a file with a zeroed entry
// is still readable here — and if completeness were computed after that repair
// it would report true for every file that could be read, which is a question
// nobody needed to ask. The flag is captured before reconstruction, and this
// test is what holds it there: it zeroes an offset table entry, checks the
// file still reads, and checks it reports incomplete anyway.
func TestIsCompleteDistinguishesWrittenFromReadable(t *testing.T) {
	const w, h = 16, 16

	hdr := NewScanlineHeader(w, h)
	hdr.SetCompression(CompressionNone)
	cl := NewChannelList()
	cl.Add(Channel{Name: "Y", Type: PixelTypeHalf, XSampling: 1, YSampling: 1})
	hdr.SetChannels(cl)

	ws := &acesWriteSeeker{buf: new(bytes.Buffer)}
	wr, err := NewScanlineWriter(ws, hdr)
	if err != nil {
		t.Fatalf("NewScanlineWriter: %v", err)
	}
	fb, _ := AllocateChannels(hdr.Channels(), hdr.DataWindow())
	s := fb.Get("Y")
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			s.SetFloat32(x, y, float32(x)+float32(y)/16)
		}
	}
	wr.SetFrameBuffer(fb)
	if err := wr.WritePixels(0, h-1); err != nil {
		t.Fatalf("WritePixels: %v", err)
	}
	if err := wr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	good := ws.buf.Bytes()

	f, err := Open(bytes.NewReader(good), int64(len(good)))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !f.IsComplete() {
		t.Error("a file this package just wrote and closed reports incomplete")
	}
	if !f.PartComplete(0) {
		t.Error("part 0 of a freshly written file reports incomplete")
	}
	if f.PartComplete(7) {
		t.Error("PartComplete accepted an out-of-range part index")
	}

	// Zero one offset table entry, the damage the reference treats as grounds
	// to rebuild. The table sits immediately after the header.
	damaged := append([]byte(nil), good...)
	off := findFirstOffsetTableEntry(t, damaged)
	binary.LittleEndian.PutUint64(damaged[off:], 0)

	f2, err := Open(bytes.NewReader(damaged), int64(len(damaged)))
	if err != nil {
		t.Fatalf("Open of the damaged file: %v", err)
	}
	if f2.IsComplete() {
		t.Error("a file with a zeroed offset table entry reports complete; the " +
			"flag is being computed after reconstruction, which makes it mean " +
			"\"readable\" rather than \"written\"")
	}

	// ...and it must still be readable, or the distinction is moot.
	rfb, _ := AllocateChannels(f2.Header(0).Channels(), f2.Header(0).DataWindow())
	rd, err := NewScanlineReader(f2)
	if err != nil {
		t.Fatalf("NewScanlineReader: %v", err)
	}
	rd.SetFrameBuffer(rfb)
	if err := rd.ReadPixels(0, h-1); err != nil {
		t.Fatalf("the damaged file no longer reads, so incomplete-but-readable "+
			"is not being tested: %v", err)
	}
	if got := rfb.Get("Y").GetFloat32(3, 4); got != 3.25 {
		t.Errorf("reconstructed read gave %v at (3,4), want 3.25", got)
	}
}

// findFirstOffsetTableEntry locates the offset table in a written file.
//
// It scans byte by byte rather than in 8-byte steps: the table follows the
// header, whose length depends on the attributes written, so its entries are
// not aligned to any stride the scan could assume. Two consecutive ascending
// plausible offsets are required, because a single plausible-looking value can
// occur inside header text by chance and a table is always ascending.
func findFirstOffsetTableEntry(t *testing.T, data []byte) int {
	t.Helper()
	n := uint64(len(data))
	for i := 8; i+16 <= len(data); i++ {
		a := binary.LittleEndian.Uint64(data[i:])
		b := binary.LittleEndian.Uint64(data[i+8:])
		if a > uint64(i) && a < n && b > a && b < n {
			return i
		}
	}
	t.Fatal("no offset table entry found in the fixture")
	return 0
}
