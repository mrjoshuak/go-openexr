// Command exrmanifest locates and reports an OpenEXR ID manifest attribute
// ("idmanifest"), the attribute type Imf::IDManifest uses to carry a
// compressed table mapping per-pixel object IDs to names.
//
// Usage:
//
//	exrmanifest infile
//
// This library has no idmanifest type of its own: header.go's attribute
// reader treats any attribute type it does not recognize as opaque bytes (see
// exr/attribute.go's default case in ReadAttribute), so an idmanifest
// attribute round-trips through this library as raw, undecoded data. This
// tool exploits exactly that: it walks every part's header attributes looking
// for one whose declared type is "idmanifest", and if it finds one, reports
// the attribute's name, its byte length, and a hex dump of up to its first 64
// bytes.
//
// It deliberately does NOT decode the payload. Imf::IDManifest's on-disk
// format is a compressed (zlib, per the OpenEXR source) encoding of a set of
// name/ID mappings with its own internal structure; implementing that decoder
// is out of scope here; faking one — printing plausible-looking names and IDs
// derived from nothing real — would be worse than saying nothing, so this
// tool always says plainly that the payload is undecoded, never invents its
// contents, and exits 0 whether or not it finds an attribute to report on.
package main

import (
	"encoding/hex"
	"fmt"
	"os"

	"github.com/mrjoshuak/go-openexr/exr"
)

const version = "0.1.0"
const idManifestType = exr.AttributeType("idmanifest")
const maxDumpBytes = 64

func main() {
	args := os.Args[1:]
	for _, a := range args {
		switch a {
		case "-h", "--help":
			usageMessage(os.Stdout, true)
			os.Exit(0)
		case "--version":
			fmt.Printf("exrmanifest (go-openexr) %s\n", version)
			fmt.Println("https://github.com/mrjoshuak/go-openexr")
			os.Exit(0)
		}
	}
	if len(args) != 1 {
		usageMessage(os.Stderr, false)
		os.Exit(2)
	}

	if err := run(args[0]); err != nil {
		fmt.Fprintf(os.Stderr, "exrmanifest: %v\n", err)
		os.Exit(1)
	}
}

func usageMessage(w *os.File, verbose bool) {
	fmt.Fprintf(w, "Usage: exrmanifest infile\n")
	if verbose {
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "Report any \"idmanifest\" header attribute found in infile.")
		fmt.Fprintln(w, "This library does not decode the ID manifest payload; it only")
		fmt.Fprintln(w, "locates the attribute and describes the raw bytes it holds.")
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "Options:")
		fmt.Fprintln(w, "  -h, --help      print this message")
		fmt.Fprintln(w, "      --version   print version information")
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "Report bugs via https://github.com/mrjoshuak/go-openexr/issues")
	}
}

func run(path string) error {
	f, err := exr.OpenFile(path)
	if err != nil {
		return fmt.Errorf("opening %s: %w", path, err)
	}
	defer f.Close()

	found := false
	for part := 0; part < f.NumParts(); part++ {
		hdr := f.Header(part)
		if hdr == nil {
			continue
		}
		for _, attr := range hdr.Attributes() {
			if attr.Type != idManifestType {
				continue
			}
			found = true
			report(part, f.NumParts(), attr)
		}
	}

	if !found {
		fmt.Printf("%s: no idmanifest attribute found\n", path)
	}
	return nil
}

func report(part, numParts int, attr *exr.Attribute) {
	if numParts > 1 {
		fmt.Printf("part %d, attribute %q (type idmanifest):\n", part, attr.Name)
	} else {
		fmt.Printf("attribute %q (type idmanifest):\n", attr.Name)
	}

	raw, ok := attr.Value.([]byte)
	if !ok {
		// Should not happen: every unrecognized attribute type is decoded to
		// raw bytes. Reported rather than assumed away, in case that ever
		// changes out from under this tool.
		fmt.Printf("  value is %T, not raw bytes; this tool cannot inspect it\n", attr.Value)
		return
	}

	fmt.Printf("  length: %d bytes\n", len(raw))

	n := len(raw)
	if n > maxDumpBytes {
		n = maxDumpBytes
	}
	fmt.Printf("  first %d bytes (hex):\n", n)
	dump := hex.EncodeToString(raw[:n])
	for i := 0; i < len(dump); i += 32 {
		end := i + 32
		if end > len(dump) {
			end = len(dump)
		}
		fmt.Printf("    %s\n", dump[i:end])
	}

	fmt.Println("  this library does not decode the compressed Imf::IDManifest payload;")
	fmt.Println("  the bytes above are shown as-is, undecoded.")
}
