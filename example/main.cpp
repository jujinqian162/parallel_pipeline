#include "stdexec/__detail/__execution_fwd.hpp"
#include <algorithm>
#include <parallel_pipeline/ParallelPipeline.hpp>
#include <print>
#include <iostream>
#include <ranges>
#include <string>
#include <string_view>
#include <thread>
#include <chrono>
#include <stdexcept>
#include <exec/task.hpp>
#include <stdexec/concepts.hpp>
#include <vector>
using namespace std::chrono_literals;

// 计算斐波那契数列
uint64_t fibonacci(int n) {
    if (n <= 1) return n;
    uint64_t a = 0, b = 1;
    for (int i = 2; i <= n; ++i) {
        uint64_t c = a + b;
        a = b;
        b = c;
    }
    return b;
}
#if 1
int main(int argc, char* argv[]) {

    
    std::println("=== ParallelPipeline Demo ===");
    std::println("输入数字 n，将并行计算 fib(n*10)");
    std::println("多个任务并行处理，结果按输入顺序实时输出");
    std::println("输入 'q' 退出, 'c' 取消所有待处理任务\n");

    // 创建 pipeline - 用户只需关心：输入类型、输出类型、处理函数、结果回调
    ParallelPipeline<int, uint64_t> pipeline{{
        .num_workers = std::thread::hardware_concurrency(),
        
        // 处理函数：直接返回结果，出错则抛异常
        .processor = [](const int& input) -> uint64_t {
            int n = input * 10;
            std::println("  [Processing] 计算 fib({})...", n);
            
            // 模拟耗时计算
            std::this_thread::sleep_for(1s);
            
            // 出错时抛异常
            if (input < 0) {
                throw std::invalid_argument("输入不能为负数");
            }
            if (input > 9) {
                throw std::overflow_error("输入太大，会溢出");
            }
            
            return fibonacci(n);
        },
        
        // 成功回调
        .on_result = [](size_t seq, const int& input, const uint64_t& result) {
            std::println("\n  >>> [Result #{}] fib({}) = {}", seq, input * 10, result);
            std::print("输入数字 (q 退出, c 取消): ");
            std::cout.flush();
        },
        
        // 错误回调
        .on_error = [](size_t seq, const int& input, const std::exception& e) {
            std::println("\n  >>> [Error #{}] 输入 {} 错误: {}", seq, input, e.what());
            std::print("输入数字 (q 退出, c 取消): ");
            std::cout.flush();
        }
    }};

    std::print("输入数字 (q 退出, c 取消): ");
    std::cout.flush();

    // 主循环：读取用户输入
    std::string line;
    while (pipeline.running() && std::getline(std::cin, line)) {
        if (line == "q" || line == "quit") {
            break;
        }
        
        if (line == "c" || line == "cancel") {
            std::println("[Main] 取消所有待处理任务...");
            pipeline.cancel_all();
            std::print("输入数字 (q 退出, c 取消): ");
            std::cout.flush();
            continue;
        }
        
        std::ranges::for_each(line | std::views::split(' '), [&pipeline](auto&& sv) {
            try {
                if (sv.empty()) return;
                int num = std::stoi(std::string(std::string_view(sv)));
                size_t seq = pipeline.submit(num);
            } catch (...) {
                std::println(std::cerr, "无效输入，请输入数字");
            }
        });
        
        std::print("输入数字 (q 退出, c 取消): ");
        std::cout.flush();
    }

    std::println("\n[Main] 正在停止 pipeline...");
    pipeline.stop();
    std::println("=== 程序结束 ===");
    
    return 0;
}
#endif