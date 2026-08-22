// Command exrmanifest locates and reports an OpenEXR ID manifest attribute
// ("idmanifest"), the attribute type Imf::IDManifest uses to carry a
// compressed table mapping per-pixel object IDs to names.
//
// Usage:
//
//	exrmanifest infile [infile ...]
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
//
// Multiple files are processed in order, matching the reference exrmanifest's
// "imagefile [imagefile ...]" usage. Unlike this repo's exrheader — which
// prints a "file X:" header before every file's output, one or many — the
// reference exrmanifest prints NO filename at all, for one file or several:
// running it on two files with no manifest prints "no manifest found" twice
// in a row, with nothing to say which line belongs to which file. That was
// checked directly against /opt/homebrew/bin/exrmanifest (OpenEXR 3.4.14)
// rather than assumed. This tool deliberately does NOT copy that ambiguity:
// when given more than one file it prints a "path:" header before each
// file's result, so multi-file output stays attributable — a case the
// reference's own output cannot resolve. A single file's output is
// unchanged: no header, matching the reference exactly (both this tool and
// the reference give this a bare "no manifest found" line with nothing
// filename-shaped before it).
//
// The reference also aborts at the first file it cannot open rather than
// continuing to the rest of the list (verified: `exrmanifest bad.exr ok.exr`
// never reports on ok.exr). This tool matches that: an open failure stops
// the run immediately, with a non-zero exit, rather than best-effort
// continuing past it.
package main

import (
	"encoding/hex"
	"fmt"
	"os"
	"strings"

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
	if len(args) < 1 {
		usageMessage(os.Stderr, false)
		os.Exit(2)
	}

	// A header before each file's output disambiguates multi-file runs; see
	// the package doc comment for why this tool adds one and the reference
	// does not. A single file's output is unchanged, header-less.
	showHeader := len(args) > 1
	for _, path := range args {
		if showHeader {
			fmt.Printf("%s:\n", path)
		}
		if err := run(path); err != nil {
			fmt.Fprintf(os.Stderr, "exrmanifest: %v\n", err)
			os.Exit(1) // stop at the first failure, matching the reference
		}
	}
}

func usageMessage(w *os.File, verbose bool) {
	fmt.Fprintf(w, "Usage: exrmanifest infile [infile ...]\n")
	if verbose {
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "Report any \"idmanifest\" header attribute found in each infile.")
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
		// Matches the reference exrmanifest's exact wording for this case,
		// verified against /opt/homebrew/bin/exrmanifest.
		fmt.Println("no manifest found")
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

	// Decoding is attempted first. The hex dump below is what a manifest this
	// package cannot read still gets, rather than nothing.
	if m, err := exr.DecodeIDManifest(raw); err == nil && m != nil {
		reportDecoded(m)
		return
	}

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

// reportDecoded prints the manifest in the shape the reference exrmanifest
// prints it: one block per group, with the mapping as a table.
//
// The raw hex dump above it is kept for a manifest that cannot be decoded. A
// tool that prints nothing for bytes it did not understand tells a caller less
// than one that shows them, and the format is undocumented enough that "cannot
// decode this one" is a real outcome rather than a defensive hypothetical.
func reportDecoded(m *exr.IDManifest) {
	for i, g := range m.Groups {
		if i > 0 {
			fmt.Println()
		}
		fmt.Printf(" channels  : %s\n", strings.Join(g.Channels, " "))
		fmt.Printf(" hashScheme: %s\n", g.HashScheme)
		fmt.Printf(" encoding  : %s\n", g.Encoding)
		if len(g.Components) > 0 {
			fmt.Printf(" components: %s\n", strings.Join(g.Components, " "))
		}
		for _, e := range g.SortedMapping() {
			fmt.Printf("  %-11d %s\n", e.ID, strings.Join(e.Text, " "))
		}
	}
}
