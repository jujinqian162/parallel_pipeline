#pragma once

#include "AsyncQueue.hpp"
#include "ReorderBuffer.hpp"
#include <atomic>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <thread>
#include <variant>
#include <exec/task.hpp>
#include <exec/static_thread_pool.hpp>
#include <exec/async_scope.hpp>
#include <stdexec/execution.hpp>

template<typename Input, typename Output>
class ParallelPipeline {
public:
    // 处理函数类型：直接返回 Output，出错则抛异常
    using Processor = std::function<Output(const Input&)>;
    
    // 结果回调类型
    using ResultCallback = std::function<void(size_t seq, const Input&, const Output&)>;
    
    // 错误回调类型
    using ErrorCallback = std::function<void(size_t seq, const Input&, const std::exception&)>;

    // 配置结构体
    struct Config {
        size_t num_workers = 4;
        Processor processor;
        ResultCallback on_result;
        ErrorCallback on_error = nullptr;  // 可选
    };

private:
    // 内部结果项：成功时有 Output，失败时有异常信息
    struct ResultItem {
        Input input;
        std::optional<Output> output;          // 成功时有值
        std::optional<std::string> error_msg;  // 失败时有值
    };

    // 配置
    Config config_;
    
    // 任务队列
    AsyncQueue<Frame<Input>> task_queue_;
    
    // 结果重排序缓冲区
    std::unique_ptr<ReorderBuffer<ResultItem>> reorder_buffer_;
    
    // 线程池和协程作用域
    std::unique_ptr<exec::static_thread_pool> pool_;
    std::unique_ptr<exec::static_thread_pool> callback_pool_;  // 单线程，用于执行回调
    std::unique_ptr<exec::async_scope> scope_;
    
    // 状态管理
    std::atomic<bool> running_{false};
    std::atomic<size_t> next_seq_{0};
    std::atomic<size_t> pending_count_{0};
    
    // 后台驱动线程
    std::thread driver_thread_;

    // Worker 协程
    exec::task<void> worker(int worker_id) {
        auto worker_sched = pool_->get_scheduler();
        auto callback_sched = callback_pool_->get_scheduler();
        
        while (true) {
            Frame<Input> task = co_await task_queue_.dequeue();
            
            if (task.is_shutdown()) {
                co_return;
            }
            
            // 取消的任务：放入 reorder buffer 维持顺序，但不触发回调
            if (task.is_cancelled()) {
                auto ready_results = reorder_buffer_->put_and_flush(task.seq, ResultItem{
                    std::move(task.data), std::nullopt, std::nullopt
                });
                pending_count_--;
                
                if (!ready_results.empty()) {
                    co_await stdexec::schedule(callback_sched);
                    for (auto& [seq, item] : ready_results) {
                        handle_result(seq, std::move(item));
                    }
                }
                continue;
            }
            
            // 切换到 worker 线程执行处理
            co_await stdexec::schedule(worker_sched);
            
            ResultItem result_item{std::move(task.data), std::nullopt, std::nullopt};
            try {
                result_item.output = config_.processor(result_item.input);
            } catch (const std::exception& e) {
                result_item.error_msg = e.what();
            } catch (...) {
                result_item.error_msg = "Unknown exception";
            }
            
            // 放入重排序缓冲区，获取所有就绪结果
            auto ready_results = reorder_buffer_->put_and_flush(task.seq, std::move(result_item));
            pending_count_--;
            
            // 切换到回调线程执行回调
            if (!ready_results.empty()) {
                co_await stdexec::schedule(callback_sched);
                for (auto& [seq, item] : ready_results) {
                    handle_result(seq, std::move(item));
                }
            }
        }
    }

    // 结果回调处理
    void handle_result(size_t seq, ResultItem item) {
        if (item.output.has_value()) {
            // 成功
            if (config_.on_result) {
                config_.on_result(seq, item.input, item.output.value());
            }
        } else if (item.error_msg.has_value()) {
            // 失败（有错误信息表示是异常，不是取消）
            if (config_.on_error) {
                std::runtime_error err(item.error_msg.value());
                config_.on_error(seq, item.input, err);
            }
        }
        // 取消的任务（output 和 error_msg 都为空）不触发任何回调
    }

    // 驱动线程：运行 sync_wait
    void driver_main() {
        stdexec::sync_wait(scope_->on_empty());
    }

public:
    // 构造函数 - 立即启动 workers
    explicit ParallelPipeline(Config config)
        :   config_(std::move(config)), 
            pool_(std::make_unique<exec::static_thread_pool>(config_.num_workers)),
            callback_pool_(std::make_unique<exec::static_thread_pool>(1)),  // 单线程回调池
            scope_(std::make_unique<exec::async_scope>()), 
            running_(true)
    {
        // 创建重排序缓冲区
        reorder_buffer_ = std::make_unique<ReorderBuffer<ResultItem>>();
        
        // 启动 worker 协程
        for (size_t i = 0; i < config_.num_workers; ++i) {
            scope_->spawn(worker(static_cast<int>(i)));
        }
        
        // 启动驱动线程
        driver_thread_ = std::thread([this]() {
            driver_main();
        });
    }
    
    // 禁止拷贝
    ParallelPipeline(const ParallelPipeline&) = delete;
    ParallelPipeline& operator=(const ParallelPipeline&) = delete;
    
    // 析构函数 - 自动 stop
    ~ParallelPipeline() {
        if (running_) {
            stop();
        }
    }

    // 提交任务，返回任务序号
    size_t submit(Input input) {
        if (!running_) {
            throw std::runtime_error("Pipeline is not running");
        }
        
        size_t seq = next_seq_++;
        pending_count_++;
        
        task_queue_.enqueue(Frame<Input>{seq, std::move(input), nullptr});
        
        return seq;
    }
    
    // 请求停止（等待进行中任务完成）
    void stop() {
        if (!running_.exchange(false)) {
            return;  // 已经停止
        }
        
        // 发送关闭信号给所有 worker
        for (size_t i = 0; i < config_.num_workers; ++i) {
            task_queue_.enqueue(Frame<Input>::shutdown());
        }
        
        // 等待驱动线程结束
        if (driver_thread_.joinable()) {
            driver_thread_.join();
        }
    }
    
    // 取消所有待处理任务
    void cancel_all() {
        task_queue_.cancel_all();
    }
    
    // 检查是否正在运行
    bool running() const {
        return running_.load();
    }
    
    // 获取待处理任务数量
    size_t pending_count() const {
        return pending_count_.load();
    }
};
