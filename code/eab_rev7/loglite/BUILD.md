# LogLite-B build used in rev7 (item 6)

Source: https://github.com/benzhaotang/LogLite @68f851ef673ac6fa45f26513df08613151624bd2 (cloned 2026-11-02). The repo has two directories that differ only by case
(`LogLite-B` byte-stream, `LogLite-b` bit-stream), so a plain clone on macOS (case-insensitive APFS) mixes them; the sources were exported per directory with `git ls-tree` + `git cat-file blob`.
`LogLite-B/src` used the following changes to the upstream source (apply them locally if testing this historical control):
- `<immintrin.h>` replaced by SIMDe (`brew install simde boost`, AVX2 intrinsics emulated with NEON); `_mm_popcnt_u32` replaced by `__builtin_popcount`; Linux-only `#include <c++/10/new>` replaced by `<new>`;
- constants for long lines, as the repo's own comment for large datasets: `HEAD_BIT_LEN 8+8`, `ORIGINAL_LENGTH_COUNT 15+8`; `MAX_LEN 10000 -> 8000000` (default: lines of 10 kB or more are stored uncompressed); `Reserved_Memory 33 -> 4` (GB, decompression only).
Build: `clang++ -std=c++17 -O3 -I/opt/homebrew/include -I. compress/*.cc common/*.cc tools/*.cc -o xorc-cli` (Apple clang, arm64). Round trip checked by `run_loglite.py` (`roundtrip_chunk0_ok`).
