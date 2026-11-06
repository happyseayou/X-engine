cmake_minimum_required(VERSION 3.24)
project(xengine_cuda LANGUAGES CXX CUDA)

set(CMAKE_CUDA_STANDARD 17)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
add_library(xengine_cuda STATIC src/xengine_cuda.cu)
target_include_directories(xengine_cuda PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_options(xengine_cuda PRIVATE $<$<COMPILE_LANGUAGE:CUDA>:--use_fast_math --expt-relaxed-constexpr>)
set_target_properties(xengine_cuda PROPERTIES CUDA_ARCHITECTURES "${CMAKE_CUDA_ARCHITECTURES}")
install(TARGETS xengine_cuda ARCHIVE DESTINATION lib)
install(FILES include/xengine_cuda.h DESTINATION include)

