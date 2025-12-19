#pragma once

#include "AsyncOneShot.hpp"
#include <exec/task.hpp>
#include <deque>
#include <memory>
#include <mutex>




template<typename T>
class AsyncQueue {
    std::mutex mtx_;
    std::deque<T> items_;
    std::deque<std::shared_ptr<AsyncOneShot<T>>> waiters_;

    struct Sender {
        std::unique_ptr<AsyncQueue<T>> queue_;
    };


public:
    bool empty() {
        std::lock_guard lock{mtx_};
        return items_.empty();
    }
    void enqueue(T item) {
        std::shared_ptr<AsyncOneShot<T>> waiter = nullptr;
        {
            std::lock_guard lock{mtx_};
            if (waiters_.empty()) {
                items_.emplace_back(std::move(item));
                return;
            }
            waiter = waiters_.front();
            waiters_.pop_front();
        }
        waiter->set_value(std::move(item));
    }
    exec::task<T> dequeue() {
        auto oneshot = std::make_shared<AsyncOneShot<T>>();
        {
            std::unique_lock lock{mtx_};
            if (!items_.empty()) {
                T item = std::move(items_.front());
                items_.pop_front();
                lock.unlock();
                co_return item;
            }
            waiters_.push_back(oneshot);
        }
        T result = co_await *oneshot;
        co_return result;
    }

    // 取消所有队列中的任务（需要 T 有 cancelled 成员）
    void cancel_all() {
        std::lock_guard lock{mtx_};
        for (auto& item : items_) {
            if (item.cancelled) {
                item.cancelled->store(true);
            }
        }
    }

    // 获取队列大小
    size_t size() const {
        std::lock_guard lock{const_cast<std::mutex&>(mtx_)};
        return items_.size();
    }
};