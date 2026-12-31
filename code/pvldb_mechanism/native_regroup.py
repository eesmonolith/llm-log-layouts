#!/usr/bin/env python3
"""Recompress exact native serialization by retaining or removing frame resets."""
import argparse
import ctypes as C
import hashlib
import json
from pathlib import Path
import struct

LIB = C.CDLL("/opt/homebrew/lib/libzstd.dylib")


class Input(C.Structure):
    _fields_ = [("src", C.c_void_p), ("size", C.c_size_t), ("pos", C.c_size_t)]


class Output(C.Structure):
    _fields_ = [("dst", C.c_void_p), ("size", C.c_size_t), ("pos", C.c_size_t)]


class FrameHeader(C.Structure):
    _fields_ = [
        ("frameContentSize", C.c_uint64), ("windowSize", C.c_uint64),
        ("blockSizeMax", C.c_uint), ("frameType", C.c_int),
        ("headerSize", C.c_uint), ("dictID", C.c_uint), ("checksumFlag", C.c_uint),
        ("reserved1", C.c_uint), ("reserved2", C.c_uint),
    ]


def signature(name, result, *arguments):
    function = getattr(LIB, name)
    function.restype = result
    function.argtypes = list(arguments)
    return function


I = C.c_int
P = C.c_void_p
S = C.c_size_t
U = C.c_uint64
create = signature("ZSTD_createCCtx", P)
free = signature("ZSTD_freeCCtx", S, P)
configure = signature("ZSTD_CCtx_setParameter", S, P, I, I)
pledge = signature("ZSTD_CCtx_setPledgedSrcSize", S, P, U)
compress = signature("ZSTD_compressStream2", S, P, C.POINTER(Output), C.POINTER(Input), I)
create_dec = signature("ZSTD_createDCtx", P)
free_dec = signature("ZSTD_freeDCtx", S, P)
decoder_cap = signature("ZSTD_DCtx_setMaxWindowSize", S, P, S)
decompress_chunk = signature("ZSTD_decompressStream", S, P, C.POINTER(Output), C.POINTER(Input))
decompress = signature("ZSTD_decompress", S, P, S, P, S)
find_frame = signature("ZSTD_findFrameCompressedSize", S, P, S)
get_header = signature("ZSTD_getFrameHeader", S, C.POINTER(FrameHeader), P, S)
check_error = signature("ZSTD_isError", C.c_uint, S)
get_error = signature("ZSTD_getErrorName", C.c_char_p, S)
version = signature("ZSTD_versionString", C.c_char_p)


def checked(value: int):
    if check_error(value):
        raise ValueError(get_error(value).decode())
    return value


class FrameCompressor:
    def __init__(self, raw_bytes, window_log):
        self.context = create()
        if not self.context:
            raise MemoryError("Zstd context allocation failed")
        self.output = C.create_string_buffer(1 << 20)
        self.compressed_bytes = 0
        self.decoder = create_dec()
        if not self.decoder:
            raise MemoryError("Zstd decode context allocation failed")
        checked(decoder_cap(self.decoder, 1 << window_log))
        self.decode_output = C.create_string_buffer(1 << 20)
        self.decoded = hashlib.sha256()
        self.decoded_bytes = 0
        self.expected = hashlib.sha256()
        self.expected_bytes = raw_bytes
        self.decode_pending = 0 if raw_bytes == 0 else None
        checked(configure(self.context, 100, 3))   # ZSTD_c_compressionLevel
        checked(configure(self.context, 101, window_log))
        checked(configure(self.context, 160, 1))   # ZSTD_c_enableLongDistanceMatching
        checked(configure(self.context, 200, 1))   # ZSTD_c_contentSizeFlag
        checked(configure(self.context, 201, 0))   # ZSTD_c_checksumFlag
        checked(pledge(self.context, raw_bytes))

    def verify_output(self, target):
        if target.pos == 0:
            return
        local = Input(C.cast(self.output, P), target.pos, 0)
        while True:
            decoded = Output(C.cast(self.decode_output, P), len(self.decode_output), 0)
            prior = local.pos
            self.decode_pending = checked(
                decompress_chunk(self.decoder, C.byref(decoded), C.byref(local))
            )
            self.decoded.update(memoryview(self.decode_output)[:decoded.pos])
            self.decoded_bytes += decoded.pos
            if local.pos == local.size and (self.decode_pending == 0 or decoded.pos < decoded.size):
                break
            if local.pos == prior and decoded.pos == 0:
                raise ValueError("Decoder failed to consume compressed bytes")

    def feed(self, buffer, final=False):
        self.expected.update(memoryview(buffer))
        source = Input(C.cast(buffer, P), len(buffer), 0)
        while True:
            target = Output(C.cast(self.output, P), len(self.output), 0)
            pending = checked(compress(self.context, C.byref(target), C.byref(source),
                                       2 if final else 0))
            self.compressed_bytes += target.pos
            self.verify_output(target)
            if source.pos == source.size and (not final or pending == 0):
                break

    def close(self):
        checked(free(self.context))
        checked(free_dec(self.decoder))
        if (self.decode_pending != 0 or self.decoded_bytes != self.expected_bytes
                or self.decoded.digest() != self.expected.digest()):
            raise ValueError(f"Compressed round-trip mismatch: pending={self.decode_pending}; got {self.decoded_bytes}, expected {self.expected_bytes}; same_bytes={self.decoded.digest()==self.expected.digest()}")
        return self.compressed_bytes


def compressed_frames(path):
    with path.open("rb") as stream:
        while header := stream.read(25):
            method, compressed_size, raw_size = struct.unpack_from("<BII", header, 16)
            if method != 0x90 or compressed_size < 9 or raw_size == 0:
                raise ValueError("Expected one nonempty native Zstd frame")
            compressed = stream.read(compressed_size - 9)
            if checked(find_frame(compressed, len(compressed))) != len(compressed):
                raise ValueError("Native envelope does not wrap exactly one Zstd frame")
            frame_header = FrameHeader()
            if checked(get_header(C.byref(frame_header), compressed, len(compressed))) != 0:
                raise ValueError("Incomplete Zstd frame header")
            if frame_header.dictID != 0 or frame_header.frameContentSize != raw_size:
                raise ValueError("Unexpected dictionary or content size")
            buffer = C.create_string_buffer(raw_size)
            if checked(decompress(buffer, raw_size, compressed, len(compressed))) != raw_size:
                raise ValueError("Native frame decoded to the wrong size")
            yield buffer, len(compressed), frame_header.windowSize


def analyze_stream(path, first, window_log):
    raw_sizes, original_frames, original_windows = [], [], []
    split_sizes = []
    seen = hashlib.sha256()
    continuous = FrameCompressor(first["raw_bytes"], window_log)
    try:
        for n, (buffer, compressed_size, window) in enumerate(compressed_frames(path), start=1):
            raw_sizes.append(len(buffer))
            original_frames.append(compressed_size)
            original_windows.append(window)
            seen.update(memoryview(buffer))
            # Retain original reset locations. Use the same compressor as in
            # the continuous case, and the same physical stream byte order.
            split = FrameCompressor(len(buffer), window_log)
            try:
                split.feed(buffer, final=True)
            finally:
                split_sizes.append(split.close())
            continuous.feed(buffer, final=n == len(first["blocks"]))
    finally:
        continuous_size = continuous.close()
    if raw_sizes != first["blocks"] or any(x + 9 != y for x, y in zip(original_frames,first["compressed"])):
        raise ValueError("Frame sequence disagrees with the native aggregate receipt")
    if len(split_sizes) == 1 and split_sizes[0] != continuous_size:
        raise ValueError("One-frame negative control changed bytes")
    return dict(file=path.name, input_bytes=sum(raw_sizes), input_sha256=seen.hexdigest(),
                original_raw_frame_sizes=raw_sizes, original_frame_windows=original_windows,
                original_zstd_bytes=sum(original_frames), regrouped_zstd_bytes=continuous_size,
                reset_matched_zstd_bytes=sum(split_sizes),
                native_minus_matched_zstd_bytes=sum(original_frames)-sum(split_sizes),
                reset_cost_bytes=sum(split_sizes)-continuous_size)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("--request-only", action="store_true")
    parser.add_argument("--window-log", type=int, default=27)
    args = parser.parse_args()
    receipt = json.loads(args.input.read_text())
    result = {}
    for layout, data in receipt["layout"].items():
        if args.request_only and layout != "api":
            continue
        rows = [analyze_stream(Path(data["part_path"])/stream["file"], stream, args.window_log)
                for stream in data["files"]]
        result[layout] = dict(
            streams=rows, reset_cost_bytes=sum(x["reset_cost_bytes"] for x in rows),
            reset_matched_zstd_bytes=sum(x["reset_matched_zstd_bytes"] for x in rows),
            regrouped_zstd_bytes=sum(x["regrouped_zstd_bytes"] for x in rows),
            native_zstd_bytes=sum(x["original_zstd_bytes"] for x in rows),
        )
    result_path = args.input.parent / (f"regroup_w{args.window_log}"
                                        + ("_request_only" if args.request_only else "") + ".json")
    result_path.write_text(json.dumps(dict(
        zstd=version().decode(), tag=receipt["tag"], window_log=args.window_log,
        compressor_level=3, long_distance_matching=True,
        roundtrip_sha256_verified=True, result=result,
    ), indent=2)+"\n")
    print(receipt["tag"], {layout:{k:v for k,v in r.items() if k!="streams"}
                           for layout,r in result.items()}, result_path)


if __name__ == "__main__":
    main()
