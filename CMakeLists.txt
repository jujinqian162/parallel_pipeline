cmake_minimum_required(VERSION 3.16)
project(parallel_pipeline_project LANGUAGES CXX)

# 导出编译命令，方便 IDE 使用
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_CXX_EXTENSIONS OFF)

include(FetchContent)

# 获取 stdexec (NVIDIA/stdexec)
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/CPM.cmake)
CPMAddPackage(
    NAME stdexec
    GITHUB_REPOSITORY NVIDIA/stdexec
    GIT_TAG main
    OPTIONS
        "STDEXEC_BUILD_TESTS OFF"
        "STDEXEC_BUILD_EXAMPLES OFF"
)

# ============================================================================
# 创建 parallel_pipeline 库 (header-only, C++20)
# ============================================================================
add_library(parallel_pipeline INTERFACE)

# 设置 C++20 标准
target_compile_features(parallel_pipeline INTERFACE cxx_std_20)

# 设置头文件目录
target_include_directories(parallel_pipeline INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

# 链接依赖
target_link_libraries(parallel_pipeline INTERFACE STDEXEC::stdexec)

# MSVC 编译选项
target_compile_options(parallel_pipeline INTERFACE 
    $<$<CXX_COMPILER_ID:MSVC>:/Zc:preprocessor>
)

# ============================================================================
# 示例程序 (C++23，需要 std::println)
# ============================================================================
add_executable(demo example/main.cpp)

# 设置 C++23 标准
target_compile_features(demo PRIVATE cxx_std_23)

# 链接 parallel_pipeline 库
target_link_libraries(demo PRIVATE parallel_pipeline)
