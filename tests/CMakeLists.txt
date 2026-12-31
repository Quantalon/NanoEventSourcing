find_package(GTest QUIET)

if(NOT GTest_FOUND)
    include(FetchContent)
    FetchContent_Declare(
        googletest
        URL https://github.com/google/googletest/archive/refs/tags/v1.17.0.tar.gz
    )
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)
endif()

include(GoogleTest)

function(nes_add_gtest target_name source_file)
    add_executable(${target_name} ${source_file})
    target_link_libraries(${target_name} PRIVATE nes::core GTest::gtest_main)
    target_compile_options(${target_name} PRIVATE -Wall -Wextra -Wpedantic -Werror)
    if(TARGET nes-ctl)
        target_compile_definitions(${target_name} PRIVATE
            NES_CTL_BIN_PATH="$<TARGET_FILE:nes-ctl>")
    endif()
    gtest_discover_tests(${target_name})
endfunction()

nes_add_gtest(test_wire_and_codec          test_wire_and_codec.cpp)
nes_add_gtest(test_dedup_and_clock         test_dedup_and_clock.cpp)
nes_add_gtest(test_deterministic_timer     test_deterministic_timer.cpp)
nes_add_gtest(test_processor_and_recovery  test_processor_and_recovery.cpp)
nes_add_gtest(test_output_watermark        test_output_watermark.cpp)
nes_add_gtest(test_snapshot_and_archiver   test_snapshot_and_archiver.cpp)
nes_add_gtest(test_failover_multiprocess   test_failover_multiprocess.cpp)
nes_add_gtest(test_audit_and_cli           test_audit_and_cli.cpp)

if(NES_NO_EXCEPTIONS_TEST)
    add_executable(test_no_exceptions test_no_exceptions.cpp)
    target_link_libraries(test_no_exceptions PRIVATE nes::core)
    target_compile_options(test_no_exceptions PRIVATE
        -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
    add_test(NAME test_no_exceptions COMMAND test_no_exceptions)
endif()
