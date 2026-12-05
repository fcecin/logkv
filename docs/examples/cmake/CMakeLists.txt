cmake_minimum_required(VERSION 3.14)
project(app CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# LOGKV_DIR is the directory of your logkv checkout.
add_subdirectory(${LOGKV_DIR} logkv)

add_executable(app main.cpp)
target_link_libraries(app PRIVATE logkv)
