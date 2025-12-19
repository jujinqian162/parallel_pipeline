#pragma once

#include <coroutine>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <print> 
#include <chrono>


template<typename T>
class AsyncOneShot {
    struct SharedContext {
        std::mutex mtx;
        std::optional<T> value;
        std::coroutine_handle<> waiter = nullptr;
        bool ready = false;
    };

    std::shared_ptr<SharedContext> ctx_;
public:
    AsyncOneShot() : ctx_(std::make_shared<SharedContext>()) {}
    void set_value(T val) {
        std::unique_lock lock{ctx_->mtx};
        ctx_->value = std::move(val);
        ctx_->ready = true;
        if (ctx_->waiter) {
            auto h = ctx_->waiter;
            ctx_->waiter = nullptr;
            lock.unlock();
            h.resume();
        }
    }
    struct Awaiter {
        std::shared_ptr<SharedContext> ctx_;
        bool await_ready() {
            std::lock_guard lock{ctx_->mtx};
            return ctx_->ready;
        }
        bool await_suspend(std::coroutine_handle<> h) {
            std::lock_guard lock{ctx_->mtx};
            if (ctx_->ready) {
                return false;
            }
            ctx_->waiter = h;
            return true;
        }
        T await_resume() {
            std::lock_guard lock{ctx_->mtx};
            return std::move(*ctx_->value);
        }
    };
    
    Awaiter operator co_await() {
        return Awaiter{ctx_};
    }
};
