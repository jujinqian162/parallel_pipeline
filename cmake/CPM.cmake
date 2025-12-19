# SPDX-License-Identifier: MIT
# CPM.cmake - CMake's missing package manager
# This file is intentionally vendored to make the project self-contained.
# Source: https://github.com/cpm-cmake/CPM.cmake
# NOTE: Kept minimal via direct include of the official single-file script.

set(CPM_DOWNLOAD_VERSION 0.40.2)
set(CPM_HASH_SUM "" CACHE STRING "(Optional) Hash of CPM.cmake for reproducible builds")

if(CPM_SOURCE_CACHE)
  set(ENV{CPM_SOURCE_CACHE} "${CPM_SOURCE_CACHE}")
endif()

set(CPM_DOWNLOAD_LOCATION "${CMAKE_CURRENT_LIST_DIR}/_cpm/CPM_${CPM_DOWNLOAD_VERSION}.cmake")

if(NOT (EXISTS "${CPM_DOWNLOAD_LOCATION}"))
  file(DOWNLOAD
    "https://github.com/cpm-cmake/CPM.cmake/releases/download/v${CPM_DOWNLOAD_VERSION}/CPM.cmake"
    "${CPM_DOWNLOAD_LOCATION}"
    TLS_VERIFY ON
    SHOW_PROGRESS
  )
endif()

include("${CPM_DOWNLOAD_LOCATION}")
