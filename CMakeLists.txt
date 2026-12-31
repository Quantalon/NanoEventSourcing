cmake_minimum_required(VERSION 3.25)

project(NanoEventSourcing
    VERSION 0.1.0
    DESCRIPTION "Deterministic sub-microsecond C++23 event sourcing framework over mmapq"
    LANGUAGES C CXX
)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "NanoEventSourcing supports Linux only")
endif()

if(CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
    set(NES_IS_TOP_LEVEL ON)
else()
    set(NES_IS_TOP_LEVEL OFF)
endif()

# ── Options ────────────────────────────────────────────────────────────────
option(NES_BUILD_TOOLS        "Build nes-ctl CLI administration and audit tool" ${NES_IS_TOP_LEVEL})
option(NES_BUILD_TESTS        "Build NanoEventSourcing unit & integration tests" ${NES_IS_TOP_LEVEL})
option(NES_BUILD_EXAMPLES     "Build NanoEventSourcing C++23 examples"          ${NES_IS_TOP_LEVEL})
option(NES_NO_EXCEPTIONS_TEST "Build -fno-exceptions -fno-rtti verification"    ${NES_IS_TOP_LEVEL})
option(NES_ENABLE_ASAN        "Enable AddressSanitizer + UBSanitizer"           OFF)
option(NES_ENABLE_UBSAN       "Enable UndefinedBehaviorSanitizer"               OFF)
option(NES_ENABLE_TSAN        "Enable ThreadSanitizer"                          OFF)
option(NES_FETCH_MMAPQ_CPP    "Fetch mmapq-cpp via FetchContent if not local"   OFF)

set(NES_MMAPQ_CPP_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../mmapq-cpp"
    CACHE PATH "Path to local mmapq-cpp repository")

# Propagate sanitizer options to mmapq-cpp / mmapq before resolving dependency
if(NES_ENABLE_ASAN)
    set(MMAPQ_ENABLE_ASAN ON CACHE BOOL "Enable AddressSanitizer + UBSanitizer" FORCE)
endif()
if(NES_ENABLE_UBSAN)
    set(MMAPQ_ENABLE_UBSAN ON CACHE BOOL "Enable UndefinedBehaviorSanitizer" FORCE)
endif()
if(NES_ENABLE_TSAN)
    set(MMAPQ_ENABLE_TSAN ON CACHE BOOL "Enable ThreadSanitizer" FORCE)
endif()

# ── Resolve mmapq::cpp dependency ──────────────────────────────────────────
if(TARGET mmapq::cpp)
    message(STATUS "NanoEventSourcing: using existing mmapq::cpp target")
elseif(NOT NES_FETCH_MMAPQ_CPP AND EXISTS "${NES_MMAPQ_CPP_DIR}/CMakeLists.txt")
    message(STATUS "NanoEventSourcing: using local mmapq-cpp at ${NES_MMAPQ_CPP_DIR}")
    set(MMAPQ_CPP_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    set(MMAPQ_CPP_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
    set(MMAPQ_CPP_NO_EXCEPTIONS_TEST OFF CACHE BOOL "" FORCE)
    add_subdirectory("${NES_MMAPQ_CPP_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/_deps/mmapq-cpp")
elseif(NES_FETCH_MMAPQ_CPP)
    include(FetchContent)
    set(NES_MMAPQ_CPP_GIT_REPOSITORY "https://github.com/algoteq/mmapq-cpp.git"
        CACHE STRING "Git URL for mmapq-cpp")
    set(NES_MMAPQ_CPP_GIT_TAG "main"
        CACHE STRING "Git tag/branch for mmapq-cpp")
    FetchContent_Declare(
        mmapq-cpp
        GIT_REPOSITORY ${NES_MMAPQ_CPP_GIT_REPOSITORY}
        GIT_TAG        ${NES_MMAPQ_CPP_GIT_TAG}
    )
    FetchContent_MakeAvailable(mmapq-cpp)
else()
    find_package(mmapq-cpp CONFIG REQUIRED)
endif()

# ── Header-only core library (nes::core) ───────────────────────────────────
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

add_library(nano_event_sourcing INTERFACE)
add_library(nes::core ALIAS nano_event_sourcing)

target_compile_features(nano_event_sourcing INTERFACE cxx_std_23)
target_compile_definitions(nano_event_sourcing INTERFACE _GNU_SOURCE)

target_include_directories(nano_event_sourcing INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

target_link_libraries(nano_event_sourcing INTERFACE mmapq::cpp)

if(NES_ENABLE_ASAN)
    target_compile_options(nano_event_sourcing INTERFACE
        $<BUILD_INTERFACE:-fsanitize=address,undefined -fno-omit-frame-pointer>)
    target_link_options(nano_event_sourcing INTERFACE
        $<BUILD_INTERFACE:-fsanitize=address,undefined>)
elseif(NES_ENABLE_UBSAN)
    target_compile_options(nano_event_sourcing INTERFACE
        $<BUILD_INTERFACE:-fsanitize=undefined -fno-omit-frame-pointer>)
    target_link_options(nano_event_sourcing INTERFACE
        $<BUILD_INTERFACE:-fsanitize=undefined>)
endif()

if(NES_ENABLE_TSAN)
    target_compile_options(nano_event_sourcing INTERFACE
        $<BUILD_INTERFACE:-fsanitize=thread -fno-omit-frame-pointer>)
    target_link_options(nano_event_sourcing INTERFACE
        $<BUILD_INTERFACE:-fsanitize=thread>)
endif()

# ── CLI Tools ──────────────────────────────────────────────────────────────
if(NES_BUILD_TOOLS AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tools/CMakeLists.txt")
    add_subdirectory(tools)
endif()

# ── Examples ───────────────────────────────────────────────────────────────
if(NES_BUILD_EXAMPLES AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/examples/CMakeLists.txt")
    add_subdirectory(examples)
endif()

# ── Tests ──────────────────────────────────────────────────────────────────
if(NES_BUILD_TESTS AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/CMakeLists.txt")
    enable_testing()
    add_subdirectory(tests)
endif()

# ── Installation & CMake package export ────────────────────────────────────
install(TARGETS nano_event_sourcing
    EXPORT NanoEventSourcingTargets
)

install(DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/include/nes
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    FILES_MATCHING PATTERN "*.hpp"
)

configure_package_config_file(
    ${CMAKE_CURRENT_SOURCE_DIR}/cmake/NanoEventSourcingConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/NanoEventSourcingConfig.cmake
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/NanoEventSourcing
)

write_basic_package_version_file(
    ${CMAKE_CURRENT_BINARY_DIR}/NanoEventSourcingConfigVersion.cmake
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)

install(EXPORT NanoEventSourcingTargets
    FILE NanoEventSourcingTargets.cmake
    NAMESPACE nes::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/NanoEventSourcing
)

install(FILES
    ${CMAKE_CURRENT_BINARY_DIR}/NanoEventSourcingConfig.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/NanoEventSourcingConfigVersion.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/NanoEventSourcing
)
