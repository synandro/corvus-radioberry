// SPDX-License-Identifier: GPL-2.0-or-later
#include "device/tx_pump.hpp"

#include <algorithm>
#include <array>
#include <exception>
#include <limits>
#include <string>
#include <utility>

namespace radioberry::daemon {

TxPump::TxPump(Device& device, SpscRing<TxBlock>& ring, FaultSink sink, int wait_ms,
               std::uint32_t ring_limit_words)
    : device_(device),
      ring_(ring),
      sink_(std::move(sink)),
      wait_ms_(wait_ms),
      ring_limit_words_(ring_limit_words) {}

bool TxPump::step(const std::atomic<bool>& stop) {
    if (failed_) {
        return false;
    }
    TxBlock* block = ring_.front();
    if (block == nullptr) {
        ring_.wait(stop);
        return true;
    }
    if (!block->valid()) {
        sink_({FaultKind::TxInvalidBlock, 1,
               "TX block of " + std::to_string(block->size) + " bytes dropped"});
        ring_.pop();
        offset_ = 0;
        return true;
    }
    try {
        if (block->size == 0) {
            ring_.pop();
            ++blocks_;
            return true;
        }

        std::size_t room = std::numeric_limits<std::size_t>::max();
        if (ring_limit_words_ > 0) {
            room = ring_limit_words_ - std::min(ring_limit_words_, device_.stats().tx_ring_words);
        }

        std::array<iovec, 4> buffers;
        std::size_t count = 0;
        while (count < buffers.size()) {
            block = ring_.front(count);
            if (block == nullptr || block->size == 0 || !block->valid()) {
                break;
            }
            const std::size_t start = count == 0 ? offset_ : 0;
            const std::size_t bytes = block->size - start;
            const std::size_t words = bytes / kTxSampleBytes;
            // Finish an already admitted partial block even if the limit is reached.
            if (words > room && start == 0) {
                break;
            }
            room -= std::min(words, room);
            buffers[count++] = {block->bytes.data() + start, bytes};
        }
        if (count == 0) {
            ring_.pop();
            ++blocks_dropped_;
            return true;
        }
        if (!device_.wait(false, true, wait_ms_).writable) {
            return true;
        }
        std::size_t written = device_.write_blocks(std::span(buffers).first(count));
        bytes_ += written;
        for (std::size_t i = 0; i < count && written > 0; ++i) {
            if (written < buffers[i].iov_len) {
                offset_ += written;
                break;
            }
            written -= buffers[i].iov_len;
            ring_.pop();
            offset_ = 0;
            ++blocks_;
        }
        return true;
    } catch (const std::exception& e) {
        failed_ = true;
        sink_({FaultKind::DeviceError, 1, e.what()});
        return false;
    }
}

}  // namespace radioberry::daemon
