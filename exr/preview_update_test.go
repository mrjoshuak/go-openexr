package exr

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// previewFixture writes a file with a preview of the given size and returns its
// path together with the image samples it was written from.
func previewFixture(t *testing.T, dir string, pw, ph uint32, withPreview bool) (string, map[string][]float32) {
	t.Helper()
	const w, h = 24, 16

	hdr := NewScanlineHeader(w, h)
	hdr.SetCompression(CompressionZIP)
	cl := NewChannelList()
	for _, n := range []string{"B", "G", "R"} {
		cl.Add(Channel{Name: n, Type: PixelTypeFloat, XSampling: 1, YSampling: 1})
	}
	hdr.SetChannels(cl)

	if withPreview {
		px := make([]byte, pw*ph*4)
		for i := range px {
			px[i] = byte(i * 3)
		}
		hdr.SetPreview(Preview{Width: pw, Height: ph, Pixels: px})
	}

	want := map[string][]float32{}
	fb, _ := AllocateChannels(hdr.Channels(), hdr.DataWindow())
	for ci, n := range []string{"B", "G", "R"} {
		plane := make([]float32, w*h)
		s := fb.Get(n)
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				v := float32(ci)*1000 + float32(x) + float32(y)*0.0625
				plane[y*w+x] = v
				s.SetFloat32(x, y, v)
			}
		}
		want[n] = plane
	}

	path := filepath.Join(dir, "preview.exr")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	wr, err := NewScanlineWriter(f, hdr)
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
	f.Close()
	return path, want
}

// TestUpdatePreviewImageLeavesThePixelsAlone is the property that makes the
// call worth having.
//
// Replacing a thumbnail by rewriting the file would be correct and useless:
// the reason updatePreviewImage exists is that the frame may be hundreds of
// megabytes on shared storage and the preview is a few kilobytes of it. So the
// test checks three things — the preview changed, every image sample is
// byte-for-byte what it was, and the file's length did not move, since a
// length change would mean chunk offsets had shifted under the reader.
func TestUpdatePreviewImageLeavesThePixelsAlone(t *testing.T) {
	const pw, ph = 8, 4
	dir := t.TempDir()
	path, want := previewFixture(t, dir, pw, ph, true)

	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	replacement := make([]byte, pw*ph*4)
	for i := range replacement {
		replacement[i] = byte(255 - i)
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	st, _ := f.Stat()
	err = UpdatePreviewImage(f, st.Size(), f, Preview{Width: pw, Height: ph, Pixels: replacement})
	f.Close()
	if err != nil {
		t.Fatalf("UpdatePreviewImage: %v", err)
	}

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(after) != len(before) {
		t.Fatalf("the file changed length from %d to %d; every chunk offset after "+
			"the header would have moved", len(before), len(after))
	}

	rf, err := Open(bytes.NewReader(after), int64(len(after)))
	if err != nil {
		t.Fatalf("Open after update: %v", err)
	}
	got := rf.Header(0).Get(attrNamePreview)
	if got == nil {
		t.Fatal("the preview attribute disappeared")
	}
	gp := got.Value.(Preview)
	if !bytes.Equal(gp.Pixels, replacement) {
		t.Errorf("preview pixels were not replaced")
	}

	// And the image itself is untouched.
	fb, _ := AllocateChannels(rf.Header(0).Channels(), rf.Header(0).DataWindow())
	rd, err := NewScanlineReader(rf)
	if err != nil {
		t.Fatalf("NewScanlineReader: %v", err)
	}
	rd.SetFrameBuffer(fb)
	if err := rd.ReadPixels(0, 15); err != nil {
		t.Fatalf("ReadPixels: %v", err)
	}
	for _, n := range []string{"B", "G", "R"} {
		s := fb.Get(n)
		for y := 0; y < 16; y++ {
			for x := 0; x < 24; x++ {
				if g := s.GetFloat32(x, y); g != want[n][y*24+x] {
					t.Fatalf("channel %s (%d,%d) = %v after the preview update, want %v",
						n, x, y, g, want[n][y*24+x])
				}
			}
		}
	}
}

// TestUpdatePreviewImageRefusesWhatItCannotDo covers the two cases where
// writing in place would corrupt the file, both of which the reference also
// refuses.
func TestUpdatePreviewImageRefusesWhatItCannotDo(t *testing.T) {
	dir := t.TempDir()

	t.Run("no preview to replace", func(t *testing.T) {
		path, _ := previewFixture(t, dir, 0, 0, false)
		raw, _ := os.ReadFile(path)
		px := make([]byte, 8*4*4)
		err := UpdatePreviewImage(bytes.NewReader(raw), int64(len(raw)),
			nopWriterAt{}, Preview{Width: 8, Height: 4, Pixels: px})
		if !errors.Is(err, ErrNoPreviewAttribute) {
			t.Fatalf("got %v, want ErrNoPreviewAttribute; a file written without a "+
				"preview has no room reserved for one", err)
		}
	})

	t.Run("different dimensions", func(t *testing.T) {
		sub := filepath.Join(dir, "b")
		os.MkdirAll(sub, 0o755)
		path, _ := previewFixture(t, sub, 8, 4, true)
		raw, _ := os.ReadFile(path)
		px := make([]byte, 16*8*4)
		err := UpdatePreviewImage(bytes.NewReader(raw), int64(len(raw)),
			nopWriterAt{}, Preview{Width: 16, Height: 8, Pixels: px})
		if !errors.Is(err, ErrPreviewSizeMismatch) {
			t.Fatalf("got %v, want ErrPreviewSizeMismatch", err)
		}
	})
}

// nopWriterAt accepts writes and discards them, so a refusal test cannot pass
// by the write silently failing.
type nopWriterAt struct{}

func (nopWriterAt) WriteAt(p []byte, off int64) (int, error) { return len(p), nil }
