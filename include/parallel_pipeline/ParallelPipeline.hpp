#pragma once

#include "AsyncQueue.hpp"
#include "ReorderBuffer.hpp"
#include <atomic>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <thread>
#include <exec/task.hpp>
#include <exec/static_thread_pool.hpp>
#include <exec/async_scope.hpp>
#include <stdexec/execution.hpp>

template<typename Input, typename Output>
class ParallelPipeline {
public:
    using Processor = std::function<Output(const Input&)>;
    using ResultCallback = std::function<void(size_t seq, const Input&, const Output&)>;
    using ErrorCallback = std::function<void(size_t seq, const Input&, const std::exception&)>;

    struct Config {
        size_t num_workers = 4;
        Processor processor;
        ResultCallback on_result;
        ErrorCallback on_error = nullptr;
    };

private:
    struct ResultItem {
        Input input;
        std::optional<Output> output;
        std::optional<std::string> error_msg;
    };

    Config config_;
    
    // 任务输入队列
    AsyncQueue<Frame<Input>> task_queue_;
    
    // 结果输出队列（有序）
    AsyncQueue<std::pair<size_t, ResultItem>> output_queue_;
    
    // 重排序缓冲区
    std::unique_ptr<ReorderBuffer<ResultItem>> reorder_buffer_;
    
    // 线程池和协程作用域
    std::unique_ptr<exec::static_thread_pool> pool_;
    std::unique_ptr<exec::static_thread_pool> call_back_;

    std::unique_ptr<exec::async_scope> scope_;
    
    // 状态管理
    std::atomic<bool> running_{false};
    std::atomic<size_t> next_seq_{0};
    std::atomic<size_t> pending_count_{0};
    std::atomic<size_t> active_workers_{0};  // 活跃的 worker 数量
    
    // 驱动线程
    std::thread driver_thread_;

    // Worker 协程：只负责处理任务，结果放入 reorder_buffer
    exec::task<void> worker(int worker_id) {
        auto worker_sched = pool_->get_scheduler();
        // 切换到 worker 线程执行
        co_await exec::reschedule_coroutine_on(worker_sched);
        active_workers_++;
        
        while (true) {
            Frame<Input> task = co_await task_queue_.dequeue(); //无需担心oneshot的resume调用来自其他线程导致此处线程切换，reschedule_coroutine_on在co_return时会自动切回父协程的线程。
            if (task.is_shutdown()) {
                // 最后一个 worker 退出时，发送 shutdown 给 callback_worker
                if (active_workers_.fetch_sub(1) == 1) {
                    output_queue_.enqueue({Frame<Input>::SHUTDOWN, ResultItem{}});
                }
                co_return;
            }
            
            if (task.is_cancelled()) {
                reorder_buffer_->put(task.seq, ResultItem{
                    std::move(task.data), std::nullopt, std::nullopt
                });
                pending_count_--;
                continue;
            }
            

            ResultItem result{std::move(task.data), std::nullopt, std::nullopt};
            try {
                result.output = config_.processor(result.input);
            } catch (const std::exception& e) {
                result.error_msg = e.what();
            } catch (...) {
                result.error_msg = "Unknown exception";
            }
            
            reorder_buffer_->put(task.seq, std::move(result));
            pending_count_--;
        }
    }
    // 回调协程：从输出队列消费结果，执行回调
    exec::task<void> callback_worker() {
        auto sched = call_back_->get_scheduler();
        co_await exec::reschedule_coroutine_on(sched);  // 先切换到callback_pool reschedule_coroutine_on保证callback只会运行在那个指定线程池

        while (true) {
            auto [seq, item] = co_await output_queue_.dequeue();
            // 检查关闭信号
            if (seq == Frame<Input>::SHUTDOWN) {
                co_return;
            }
            
            // 执行回调
            if (item.output.has_value()) {
                if (config_.on_result) {
                    config_.on_result(seq, item.input, item.output.value());
                }
            } else if (item.error_msg.has_value()) {
                if (config_.on_error) {
                    std::runtime_error err(item.error_msg.value());
                    config_.on_error(seq, item.input, err);
                }
            }
            // 取消的任务不触发回调
        }
    }

    void driver_main() {
        stdexec::sync_wait(scope_->on_empty());
    }

public:
    explicit ParallelPipeline(Config config)
        : config_(std::move(config)),
          pool_(std::make_unique<exec::static_thread_pool>(config_.num_workers)),
          call_back_(std::make_unique<exec::static_thread_pool>(1)),
          scope_(std::make_unique<exec::async_scope>()),
          running_(true)
    {
        // 创建重排序缓冲区，连接到输出队列
        reorder_buffer_ = std::make_unique<ReorderBuffer<ResultItem>>(&output_queue_);
        
        // 启动 worker 协程
        for (size_t i = 0; i < config_.num_workers; ++i) {
            scope_->spawn(worker(static_cast<int>(i)));
        }
        
        // 启动回调协程
        scope_->spawn(callback_worker());
        
        // 启动驱动线程
        driver_thread_ = std::thread([this]() { driver_main(); });
    }
    
    ParallelPipeline(const ParallelPipeline&) = delete;
    ParallelPipeline& operator=(const ParallelPipeline&) = delete;
    
    ~ParallelPipeline() {
        if (running_) {
            stop();
        }
    }

    size_t submit(Input input) {
        if (!running_) {
            throw std::runtime_error("Pipeline is not running");
        }
        
        size_t seq = next_seq_++;
        pending_count_++;
        task_queue_.enqueue(Frame<Input>{seq, std::move(input), nullptr});
        return seq;
    }
    
    void stop() {
        if (!running_.exchange(false)) {
            return;
        }
        
        // 发送 shutdown 给所有 workers
        // 最后一个 worker 退出时会自动发送 shutdown 给 callback_worker
        for (size_t i = 0; i < config_.num_workers; ++i) {
            task_queue_.enqueue(Frame<Input>::shutdown());
        }
        
        if (driver_thread_.joinable()) {
            driver_thread_.join();
        }
    }
    
    void cancel_all() {
        task_queue_.cancel_all();
    }
    
    bool running() const {
        return running_.load();
    }
    
    size_t pending_count() const {
        return pending_count_.load();
    }
};
