// exrbench times libOpenEXR writing and reading one scanline image, so this
// library's codecs can be quoted against the C++ implementation rather than
// against their own history.
//
//   exrbench <codec> <width> <height> <reps> [threads]
//
// codec is one of zip, b44, dwab, piz, none. It prints two lines:
//
//   write <codec> <best-milliseconds>
//   read  <codec> <best-milliseconds>
//
// Best-of-reps rather than mean: the interesting quantity is how fast the
// implementation goes when the machine lets it, and a mean on a laptop mostly
// measures what else was running. Both sides of the comparison use the same
// rule, the same pixel data and the same image size, which is what makes the
// ratio mean anything.
//
// threads sets libOpenEXR's global thread count and defaults to 0, which is
// what the library does unless a caller says otherwise: no worker threads at
// all. That default is why the comparison has to be run twice. This library's
// scanline writer encodes chunks in parallel, so timing it against a
// single-threaded libOpenEXR measures the thread count and not the codec.
// Quoting both settings is the only honest form of the number.
//
// The pixel content is a deterministic gradient with per-channel variation.
// Content matters for a lossy codec — B44's cost depends on how many shifts
// its search needs, DWA's on the quantised coefficients — so both sides must
// see identical samples, and "identical" here means the same function of x, y
// and channel, written out in both languages.
#include <ImfChannelList.h>
#include <ImfFrameBuffer.h>
#include <ImfHeader.h>
#include <ImfInputFile.h>
#include <ImfOutputFile.h>
#include <ImathBox.h>
#include <ImfThreading.h>
#include <half.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

using namespace Imf;
using namespace Imath;

static Compression codecFor(const std::string &name) {
    if (name == "zip") return ZIP_COMPRESSION;
    if (name == "b44") return B44_COMPRESSION;
    if (name == "dwab") return DWAB_COMPRESSION;
    if (name == "piz") return PIZ_COMPRESSION;
    if (name == "none") return NO_COMPRESSION;
    fprintf(stderr, "unknown codec %s\n", name.c_str());
    exit(2);
}

int main(int argc, char **argv) {
    if (argc != 5 && argc != 6) {
        fprintf(stderr, "usage: exrbench <codec> <width> <height> <reps> [threads]\n");
        return 2;
    }
    const std::string codec = argv[1];
    const int w = atoi(argv[2]);
    const int h = atoi(argv[3]);
    const int reps = atoi(argv[4]);
    const int threads = (argc == 6) ? atoi(argv[5]) : 0;
    setGlobalThreadCount(threads);
    const char *path = "/tmp/exrbench_cpp.exr";

    // The same sample function the Go side uses.
    std::vector<half> R(w * h), G(w * h), B(w * h);
    for (int y = 0; y < h; y++) {
        for (int x = 0; x < w; x++) {
            const int i = y * w + x;
            R[i] = half(0.5f + 0.4f * float((x * 7 + y * 3) % 251) / 251.0f);
            G[i] = half(0.25f + 0.5f * float((x * 13 + y * 11) % 241) / 241.0f);
            B[i] = half(0.125f + 0.75f * float((x * 5 + y * 17) % 233) / 233.0f);
        }
    }

    double bestWrite = 1e30, bestRead = 1e30;
    for (int r = 0; r < reps; r++) {
        {
            Header hdr(w, h);
            hdr.compression() = codecFor(codec);
            hdr.channels().insert("R", Channel(HALF));
            hdr.channels().insert("G", Channel(HALF));
            hdr.channels().insert("B", Channel(HALF));

            auto t0 = std::chrono::steady_clock::now();
            OutputFile out(path, hdr);
            FrameBuffer fb;
            fb.insert("R", Slice(HALF, (char *)R.data(), sizeof(half), sizeof(half) * w));
            fb.insert("G", Slice(HALF, (char *)G.data(), sizeof(half), sizeof(half) * w));
            fb.insert("B", Slice(HALF, (char *)B.data(), sizeof(half), sizeof(half) * w));
            out.setFrameBuffer(fb);
            out.writePixels(h);
            auto t1 = std::chrono::steady_clock::now();
            double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
            if (ms < bestWrite) bestWrite = ms;
        }
        {
            std::vector<half> r2(w * h), g2(w * h), b2(w * h);
            auto t0 = std::chrono::steady_clock::now();
            InputFile in(path);
            FrameBuffer fb;
            fb.insert("R", Slice(HALF, (char *)r2.data(), sizeof(half), sizeof(half) * w));
            fb.insert("G", Slice(HALF, (char *)g2.data(), sizeof(half), sizeof(half) * w));
            fb.insert("B", Slice(HALF, (char *)b2.data(), sizeof(half), sizeof(half) * w));
            in.setFrameBuffer(fb);
            in.readPixels(0, h - 1);
            auto t1 = std::chrono::steady_clock::now();
            double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
            if (ms < bestRead) bestRead = ms;
        }
    }

    printf("write %s %.3f\n", codec.c_str(), bestWrite);
    printf("read %s %.3f\n", codec.c_str(), bestRead);
    fprintf(stderr, "threads %d\n", threads);
    return 0;
}
