// Count Zstandard output bytes for identical streamed input under matched profiles.
// Build with the installed libzstd. Payloads are never written to disk.
#include <zstd.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <vector>

constexpr std::size_t MiB = 1u << 20;

void check(std::size_t status) {
    if (ZSTD_isError(status)) {
        throw std::runtime_error(ZSTD_getErrorName(status));
    }
}

struct Profile {
    const char* name;
    int window_log;
    std::size_t frame_bytes;  // Zero means a single continuous frame.
    std::size_t initial_frame_bytes;
};

class Compressor {
public:
    explicit Compressor(Profile profile)
        : profile_(profile),
          capacity_(profile.initial_frame_bytes),
          output_(ZSTD_CStreamOutSize()) {
        if (!context_) {
            throw std::runtime_error("cannot allocate compressor");
        }
        set(ZSTD_c_compressionLevel, 3);
        set(ZSTD_c_windowLog, profile.window_log);
        set(ZSTD_c_enableLongDistanceMatching, 1);
        // Use identical LDM tuning for the two window settings.
        set(ZSTD_c_ldmHashLog, 20);
        set(ZSTD_c_ldmMinMatch, 64);
        set(ZSTD_c_ldmBucketSizeLog, 3);
        set(ZSTD_c_ldmHashRateLog, 7);
        set(ZSTD_c_contentSizeFlag, 0);
        set(ZSTD_c_checksumFlag, 0);
        set(ZSTD_c_nbWorkers, 0);
    }

    Compressor(const Compressor&) = delete;
    Compressor& operator=(const Compressor&) = delete;
    ~Compressor() { ZSTD_freeCCtx(context_); }

    void push(const char* bytes, std::size_t size) {
        while (size > 0) {
            if (capacity_ && frame_input_ == capacity_) {
                finish_frame();
                check(ZSTD_CCtx_reset(context_, ZSTD_reset_session_only));
                capacity_ = profile_.frame_bytes;
            }
            const auto take = capacity_ ? std::min(size, capacity_ - frame_input_) : size;
            ZSTD_inBuffer input{bytes, take, 0};
            while (input.pos < input.size) {
                ZSTD_outBuffer output{output_.data(), output_.size(), 0};
                check(ZSTD_compressStream2(context_, &output, &input, ZSTD_e_continue));
                compressed_ += output.pos;
            }
            bytes += take;
            size -= take;
            input_bytes_ += take;
            frame_input_ += take;
        }
    }

    void finish_frame() {
        ZSTD_inBuffer input{nullptr, 0, 0};
        std::size_t remaining;
        do {
            ZSTD_outBuffer output{output_.data(), output_.size(), 0};
            remaining = ZSTD_compressStream2(context_, &output, &input, ZSTD_e_end);
            check(remaining);
            compressed_ += output.pos;
        } while (remaining);
        frames_++;
        frame_input_ = 0;
    }

    void report() {
        finish_frame();
        std::cout << profile_.name << ',' << input_bytes_ << ',' << compressed_
                  << ',' << frames_ << ',' << profile_.window_log << '\n';
    }

private:
    void set(ZSTD_cParameter parameter, int value) {
        check(ZSTD_CCtx_setParameter(context_, parameter, value));
    }

    Profile profile_;
    std::size_t capacity_;
    std::vector<char> output_;
    ZSTD_CCtx* context_ = ZSTD_createCCtx();
    std::uint64_t input_bytes_ = 0;
    std::uint64_t compressed_ = 0;
    std::uint64_t frames_ = 0;
    std::size_t frame_input_ = 0;
};

int main(int argc, char**) {
    try {
        if (argc != 1) {
            throw std::runtime_error("expected a byte stream on stdin and no arguments");
        }
        const auto F = 128 * MiB;
        std::array<Compressor, 4> compressors{
            Compressor({"split128_w128", 27, F, F}),
            Compressor({"split128_offset64_w128", 27, F, F / 2}),
            Compressor({"continuous_w128", 27, 0, 0}),
            Compressor({"continuous_w512", 29, 0, 0}),
        };
        std::vector<char> input(MiB);
        while (std::cin) {
            std::cin.read(input.data(), input.size());
            if (const auto n = std::cin.gcount()) {
                for (auto& compressor : compressors) {
                    compressor.push(input.data(), static_cast<std::size_t>(n));
                }
            }
        }
        if (std::cin.bad()) {
            throw std::runtime_error("failed reading stream");
        }
        std::cout << "profile,input_B,compressed_B,frames,window_log\n";
        for (auto& compressor : compressors) {
            compressor.report();
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
