# ParallelPipeline

一个基于 C++20 协程的高性能并行处理框架，支持多 Worker 并行处理任务，并保证结果按提交顺序输出。

## 特性

- **并行处理**：多个 Worker 协程并行处理任务，充分利用多核 CPU
- **有序输出**：无论任务完成顺序如何，结果始终按提交顺序回调输出
- **异步等待**：队列为空时 Worker 自动挂起，不占用 CPU 资源
- **异常处理**：自动捕获处理函数中的异常，通过 `on_error` 回调通知用户
- **全局取消**：支持取消所有待处理任务
- **优雅停止**：停止时等待进行中的任务完成
- **零拷贝设计**：基于 header-only 库，无需编译

## 依赖

- C++20 编译器（GCC 11+, Clang 14+, MSVC 19.29+）
- [stdexec](https://github.com/NVIDIA/stdexec) - NVIDIA 的 C++ Senders/Receivers 实现
- CMake 3.16+

## 项目结构

```
parallel_pipeline/
├── CMakeLists.txt
├── README.md
├── cmake/
│   └── CPM.cmake              # 包管理器
├── include/
│   └── parallel_pipeline/
│       ├── ParallelPipeline.hpp   # 主要 API
│       ├── AsyncQueue.hpp         # 异步队列
│       ├── AsyncOneShot.hpp       # 一次性异步事件
│       └── ReorderBuffer.hpp      # 重排序缓冲区
└── example/
    └── main.cpp                   # 使用示例
```

## 快速开始

### 构建

```bash
# 克隆项目
git clone https://github.com/jujinqian162/parallel_pipeline.git
cd parallel_pipeline

# 构建
cmake -B build
cmake --build build

# 运行示例
./build/demo
```

### 基本用法

```cpp
#include <parallel_pipeline/ParallelPipeline.hpp>

int main() {
    // 创建 pipeline
    ParallelPipeline<int, std::string> pipeline{{
        .num_workers = 4,
        
        // 处理函数：输入 -> 输出，出错则抛异常
        .processor = [](const int& input) -> std::string {
            if (input < 0) {
                throw std::invalid_argument("输入不能为负数");
            }
            return "结果: " + std::to_string(input * 2);
        },
        
        // 成功回调（按提交顺序调用）
        .on_result = [](size_t seq, const int& input, const std::string& result) {
            std::cout << "[#" << seq << "] " << result << std::endl;
        },
        
        // 错误回调（可选）
        .on_error = [](size_t seq, const int& input, const std::exception& e) {
            std::cerr << "[#" << seq << "] 错误: " << e.what() << std::endl;
        }
    }};

    // 提交任务
    pipeline.submit(1);
    pipeline.submit(2);
    pipeline.submit(3);

    // 停止 pipeline（等待所有任务完成）
    pipeline.stop();
    
    return 0;
}
```

## API 参考

### ParallelPipeline<Input, Output>

#### 配置项

| 字段 | 类型 | 说明 |
|------|------|------|
| `num_workers` | `size_t` | Worker 数量，默认 4 |
| `processor` | `Output(const Input&)` | 处理函数，出错时抛异常 |
| `on_result` | `void(size_t, const Input&, const Output&)` | 成功回调 |
| `on_error` | `void(size_t, const Input&, const std::exception&)` | 错误回调（可选） |

#### 方法

| 方法 | 说明 |
|------|------|
| `submit(Input)` | 提交任务，返回任务序号 |
| `stop()` | 停止 pipeline，等待进行中任务完成 |
| `cancel_all()` | 取消所有待处理任务 |
| `running()` | 检查是否正在运行 |
| `pending_count()` | 获取待处理任务数量 |

## 工作原理

```
                    ┌─────────────────────────────────────────┐
  submit(input)     │           ParallelPipeline              │
       │            │                                         │
       ▼            │  ┌─────────────┐                        │
  ┌─────────┐       │  │ AsyncQueue  │ ◄── Frame{seq, data}   │
  │ 任务入队 │ ────► │  │ (异步队列)  │                        │
  └─────────┘       │  └──────┬──────┘                        │
                    │         │                               │
                    │         ▼                               │
                    │  ┌──────────────────────────────┐       │
                    │  │      Worker Coroutines       │       │
                    │  │  ┌────┐ ┌────┐ ┌────┐ ┌────┐ │       │
                    │  │  │ W0 │ │ W1 │ │ W2 │ │ W3 │ │       │
                    │  │  └──┬─┘ └──┬─┘ └──┬─┘ └──┬─┘ │       │
                    │  │     └──────┼──────┼──────┘   │       │
                    │  │            ▼                 │       │
                    │  │     processor(input)         │       │
                    │  └────────────┬─────────────────┘       │
                    │               ▼                         │
                    │  ┌─────────────────────────┐            │
                    │  │     ReorderBuffer       │            │
                    │  │   (按序号重排输出)       │            │
                    │  └───────────┬─────────────┘            │
                    │              ▼                          │
                    │   on_result(seq, input, output)         │
                    │   on_error(seq, input, exception)       │
                    └─────────────────────────────────────────┘
```

### 核心组件

1. **AsyncQueue**：异步队列，支持协程 `co_await`，队列为空时自动挂起
2. **ReorderBuffer**：重排序缓冲区，确保结果按序号顺序输出
3. **Worker Coroutines**：多个 Worker 协程并行从队列取任务处理

### 有序输出原理

```
提交顺序:  Task#0 → Task#1 → Task#2 → Task#3
完成顺序:  Task#2 → Task#0 → Task#3 → Task#1  (并行处理，完成顺序不确定)
输出顺序:  Task#0 → Task#1 → Task#2 → Task#3  (ReorderBuffer 保证有序)
```

当 Task#2 先完成时，它会被缓存在 ReorderBuffer 中，等待 Task#0 和 Task#1 完成后才会按顺序输出。

## 应用场景

- **视频流处理**：帧按顺序到达，并行处理，按顺序输出
- **批量 API 请求**：并行请求，结果按请求顺序返回
- **流式数据处理**：实时数据流的并行处理和有序输出
- **并行编译**：多文件并行编译，错误信息按文件顺序显示

## 示例输出

```
=== ParallelPipeline Demo ===
输入数字 n，将并行计算 fib(n*10)
多个任务并行处理，结果按输入顺序实时输出
输入 'q' 退出, 'c' 取消所有待处理任务

输入数字 (q 退出, c 取消): 5
[Main] 已提交任务 #0: 计算 fib(50)
输入数字 (q 退出, c 取消): 3
[Main] 已提交任务 #1: 计算 fib(30)
输入数字 (q 退出, c 取消): 8
[Main] 已提交任务 #2: 计算 fib(80)
  [Processing] 计算 fib(50)...
  [Processing] 计算 fib(30)...
  [Processing] 计算 fib(80)...

  >>> [Result #0] fib(50) = 12586269025    ← 按提交顺序输出
  >>> [Result #1] fib(30) = 832040
  >>> [Result #2] fib(80) = 23416728348467685
```

## 在你的项目中使用

### 方法 1：作为子目录

```cmake
add_subdirectory(parallel_pipeline)
target_link_libraries(your_target PRIVATE parallel_pipeline)
```

### 方法 2：使用 CPM

```cmake
CPMAddPackage(
    NAME parallel_pipeline
    GITHUB_REPOSITORY your-repo/parallel_pipeline
    GIT_TAG main
)
target_link_libraries(your_target PRIVATE parallel_pipeline)
```

### 方法 3：直接复制头文件

将 `include/parallel_pipeline/` 目录复制到你的项目中，并确保链接 stdexec。

## 注意事项

1. **线程安全**：`submit()` 是线程安全的，可以从多个线程调用
2. **回调线程**：`on_result` 和 `on_error` 在 Worker 线程中调用，注意线程安全
3. **异常处理**：`processor` 中的异常会被捕获并传递给 `on_error`
4. **生命周期**：确保 pipeline 在所有任务完成前不被销毁

## 许可证

MIT License
