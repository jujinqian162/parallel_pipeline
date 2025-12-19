#pragma once

#include <cstddef>
#include <functional>
#include <mutex>
#include <unordered_map>

template<typename T>
struct Frame {
    size_t seq;
    T data;
    std::shared_ptr<std::atomic<bool>> cancelled;  // 取消标志
    
    // 特殊值表示关闭信号
    static constexpr size_t SHUTDOWN = static_cast<size_t>(-1);
    bool is_shutdown() const { return seq == SHUTDOWN; }
    bool is_cancelled() const { return cancelled && cancelled->load(); }
    static Frame shutdown() { return Frame{SHUTDOWN, T{}, nullptr}; }
};

template<typename T>
class ReorderBuffer {
    std::mutex mtx_;
    size_t next_seq_ = 0;
    std::unordered_map<size_t, T> buffer_;
    std::function<void(size_t, T)> output_callback_;  // (seq, result)

public:
    explicit ReorderBuffer(std::function<void(size_t, T)> callback)
        : output_callback_(std::move(callback)) {}

    void put(size_t seq, T result) {
        std::lock_guard lock{mtx_};
        buffer_[seq] = std::move(result);
        flush_ready();
    }

    size_t next_expected() const {
        std::lock_guard lock{const_cast<std::mutex&>(mtx_)};
        return next_seq_;
    }

private:
    void flush_ready() {
        while (buffer_.contains(next_seq_)) {
            T result = std::move(buffer_[next_seq_]);
            buffer_.erase(next_seq_);
            output_callback_(next_seq_, std::move(result));
            next_seq_++;
        }
    }
};