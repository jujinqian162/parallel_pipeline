#pragma once

#include <cstddef>
#include <mutex>
#include <unordered_map>
#include <vector>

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

public:
    ReorderBuffer() = default;

    // 放入结果并返回所有连续就绪的结果
    std::vector<std::pair<size_t, T>> put_and_flush(size_t seq, T result) {
        std::lock_guard lock{mtx_};
        buffer_[seq] = std::move(result);
        
        std::vector<std::pair<size_t, T>> ready;
        while (buffer_.contains(next_seq_)) {
            ready.emplace_back(next_seq_, std::move(buffer_[next_seq_]));
            buffer_.erase(next_seq_);
            next_seq_++;
        }
        return ready;
    }

    size_t next_expected() const {
        std::lock_guard lock{const_cast<std::mutex&>(mtx_)};
        return next_seq_;
    }
};