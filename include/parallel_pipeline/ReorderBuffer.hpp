#pragma once

#include "AsyncQueue.hpp"
#include <cstddef>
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
    mutable std::mutex mtx_;
    size_t next_seq_ = 0;
    std::unordered_map<size_t, T> buffer_;
    AsyncQueue<std::pair<size_t, T>>* output_queue_;

public:
    explicit ReorderBuffer(AsyncQueue<std::pair<size_t, T>>* output_queue)
        : output_queue_(output_queue) {}

    // 放入结果，自动 flush 就绪的结果到输出队列
    void put(size_t seq, T result) {
        std::lock_guard lock{mtx_};
        buffer_[seq] = std::move(result);
        
        // flush 所有连续就绪的结果
        while (buffer_.contains(next_seq_)) {
            output_queue_->enqueue({next_seq_, std::move(buffer_[next_seq_])});
            buffer_.erase(next_seq_);
            next_seq_++;
        }
    }

    size_t next_expected() const {
        std::lock_guard lock{mtx_};
        return next_seq_;
    }
};
