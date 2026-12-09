cmake_minimum_required(VERSION 3.21)
project(vexio LANGUAGES CXX)

add_library(vexio INTERFACE)
add_library(vexio::vexio ALIAS vexio)

target_compile_features(vexio INTERFACE cxx_std_23)

target_include_directories(vexio INTERFACE
    "${CMAKE_CURRENT_SOURCE_DIR}/include"
)


if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    target_compile_options(vexio INTERFACE -fcoroutines)
endif()

add_subdirectory(test)