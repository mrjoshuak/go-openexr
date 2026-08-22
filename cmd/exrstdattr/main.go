// Command exrstdattr sets header attributes on a copy of an existing OpenEXR
// file, leaving the pixel data itself untouched.
//
// Usage:
//
//	exrstdattr [options] infile outfile
//
// Options:
//
//	-owner <string>          set the "owner" attribute
//	-comments <string>       set the "comments" attribute
//	-capDate <string>        set the "capDate" attribute
//	-string <name> <value>   set an arbitrary string attribute
//	-float <name> <value>    set an arbitrary float attribute
//	-int <name> <value>      set an arbitrary int attribute
//	-erase <name>            remove an attribute
//	-h, --help               print this message
//	    --version            print version information
//
// Options are applied to the header in the order they appear on the command
// line, mirroring the reference exrstdattr: a later -erase of a name set
// earlier in the same invocation removes it again, and a later -string,
// -float or -int for the same name overwrites the earlier value.
//
// exrstdattr copies the input's pixel data through unchanged. It preserves
// the original compression, data window, display window and channel list
// exactly as they appear in infile — those are never things this tool sets.
//
// It deliberately supports only scanline input, the same restriction
// ScanlineReader itself imposes: a tiled copier is a different problem
// already covered by exrmaketiled, and reusing that machinery here would
// duplicate it for no benefit to what this tool is for.
package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/mrjoshuak/go-openexr/exr"
)

const version = "0.1.0"

// op is one attribute edit, applied to the header in command-line order.
type op struct {
	kind  string // "owner", "comments", "capDate", "string", "float", "int", "erase"
	name  string
	value string
}

type config struct {
	inFile  string
	outFile string
	ops     []op
}

func main() {
	cfg, err := parseArgs(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "exrstdattr: %v\n", err)
		os.Exit(2)
	}
	if cfg == nil {
		os.Exit(0) // help or version was printed
	}
	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "exrstdattr: %v\n", err)
		os.Exit(1)
	}
}

func parseArgs(args []string) (*config, error) {
	if len(args) == 0 {
		usageMessage(os.Stderr, false)
		return nil, fmt.Errorf("missing input and output files")
	}

	cfg := &config{}
	var positional []string

	need := func(i, n int) error {
		if i+n >= len(args) {
			return fmt.Errorf("missing argument(s) for %s", args[i])
		}
		return nil
	}

	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch arg {
		case "-h", "--help":
			usageMessage(os.Stdout, true)
			return nil, nil

		case "--version":
			fmt.Printf("exrstdattr (go-openexr) %s\n", version)
			fmt.Println("https://github.com/mrjoshuak/go-openexr")
			return nil, nil

		case "-owner":
			if err := need(i, 1); err != nil {
				return nil, err
			}
			i++
			cfg.ops = append(cfg.ops, op{kind: "owner", value: args[i]})

		case "-comments":
			if err := need(i, 1); err != nil {
				return nil, err
			}
			i++
			cfg.ops = append(cfg.ops, op{kind: "comments", value: args[i]})

		case "-capDate":
			if err := need(i, 1); err != nil {
				return nil, err
			}
			i++
			cfg.ops = append(cfg.ops, op{kind: "capDate", value: args[i]})

		case "-string":
			if err := need(i, 2); err != nil {
				return nil, err
			}
			name, value := args[i+1], args[i+2]
			i += 2
			cfg.ops = append(cfg.ops, op{kind: "string", name: name, value: value})

		case "-float":
			if err := need(i, 2); err != nil {
				return nil, err
			}
			name, value := args[i+1], args[i+2]
			i += 2
			cfg.ops = append(cfg.ops, op{kind: "float", name: name, value: value})

		case "-int":
			if err := need(i, 2); err != nil {
				return nil, err
			}
			name, value := args[i+1], args[i+2]
			i += 2
			cfg.ops = append(cfg.ops, op{kind: "int", name: name, value: value})

		case "-erase":
			if err := need(i, 1); err != nil {
				return nil, err
			}
			i++
			cfg.ops = append(cfg.ops, op{kind: "erase", name: args[i]})

		default:
			if strings.HasPrefix(arg, "-") {
				return nil, fmt.Errorf("unknown option: %s", arg)
			}
			positional = append(positional, arg)
		}
	}

	if len(positional) < 2 {
		usageMessage(os.Stderr, false)
		return nil, fmt.Errorf("missing input and/or output file")
	}
	if len(positional) > 2 {
		return nil, fmt.Errorf("too many arguments")
	}

	cfg.inFile = positional[0]
	cfg.outFile = positional[1]
	if cfg.inFile == cfg.outFile {
		return nil, fmt.Errorf("input and output cannot be the same file")
	}
	return cfg, nil
}

func usageMessage(w *os.File, verbose bool) {
	fmt.Fprintf(w, "Usage: exrstdattr [options] infile outfile\n")
	if verbose {
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "Copy infile to outfile, setting or removing header attributes on the way.")
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "Options:")
		fmt.Fprintln(w, "  -owner <string>          set the \"owner\" attribute")
		fmt.Fprintln(w, "  -comments <string>       set the \"comments\" attribute")
		fmt.Fprintln(w, "  -capDate <string>        set the \"capDate\" attribute")
		fmt.Fprintln(w, "  -string <name> <value>   set an arbitrary string attribute")
		fmt.Fprintln(w, "  -float <name> <value>    set an arbitrary float attribute")
		fmt.Fprintln(w, "  -int <name> <value>      set an arbitrary int attribute")
		fmt.Fprintln(w, "  -erase <name>            remove an attribute")
		fmt.Fprintln(w, "  -h, --help               print this message")
		fmt.Fprintln(w, "      --version            print version information")
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "Report bugs via https://github.com/mrjoshuak/go-openexr/issues")
	}
}

func run(cfg *config) error {
	f, err := exr.OpenFile(cfg.inFile)
	if err != nil {
		return fmt.Errorf("opening %s: %w", cfg.inFile, err)
	}
	defer f.Close()

	hdr := f.Header(0)
	if hdr == nil {
		return fmt.Errorf("%s: no header for part 0", cfg.inFile)
	}
	if hdr.IsTiled() {
		return fmt.Errorf("%s: is tiled; exrstdattr only supports scanline images", cfg.inFile)
	}

	for _, o := range cfg.ops {
		if err := applyOp(hdr, o); err != nil {
			return err
		}
	}

	dw := hdr.DataWindow()
	fb, _ := exr.AllocateChannels(hdr.Channels(), dw)

	reader, err := exr.NewScanlineReader(f)
	if err != nil {
		return fmt.Errorf("creating reader: %w", err)
	}
	reader.SetFrameBuffer(fb)
	if err := reader.ReadPixels(int(dw.Min.Y), int(dw.Max.Y)); err != nil {
		return fmt.Errorf("reading pixels: %w", err)
	}

	out, err := os.Create(cfg.outFile)
	if err != nil {
		return fmt.Errorf("creating %s: %w", cfg.outFile, err)
	}
	defer out.Close()

	writer, err := exr.NewScanlineWriter(out, hdr)
	if err != nil {
		return fmt.Errorf("creating writer: %w", err)
	}
	writer.SetFrameBuffer(fb)
	if err := writer.WritePixels(int(dw.Min.Y), int(dw.Max.Y)); err != nil {
		return fmt.Errorf("writing pixels: %w", err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("closing %s: %w", cfg.outFile, err)
	}
	return nil
}

func applyOp(hdr *exr.Header, o op) error {
	switch o.kind {
	case "owner":
		hdr.Set(&exr.Attribute{Name: "owner", Type: exr.AttrTypeString, Value: o.value})
	case "comments":
		hdr.Set(&exr.Attribute{Name: "comments", Type: exr.AttrTypeString, Value: o.value})
	case "capDate":
		hdr.Set(&exr.Attribute{Name: "capDate", Type: exr.AttrTypeString, Value: o.value})
	case "string":
		hdr.Set(&exr.Attribute{Name: o.name, Type: exr.AttrTypeString, Value: o.value})
	case "float":
		v, err := strconv.ParseFloat(o.value, 32)
		if err != nil {
			return fmt.Errorf("-float %s: %q is not a number: %w", o.name, o.value, err)
		}
		hdr.Set(&exr.Attribute{Name: o.name, Type: exr.AttrTypeFloat, Value: float32(v)})
	case "int":
		v, err := strconv.ParseInt(o.value, 10, 32)
		if err != nil {
			return fmt.Errorf("-int %s: %q is not an integer: %w", o.name, o.value, err)
		}
		hdr.Set(&exr.Attribute{Name: o.name, Type: exr.AttrTypeInt, Value: int32(v)})
	case "erase":
		hdr.Remove(o.name)
	default:
		return fmt.Errorf("internal error: unknown op kind %q", o.kind)
	}
	return nil
}
