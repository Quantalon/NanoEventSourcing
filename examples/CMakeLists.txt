function(nes_add_example target_name source_file)
    add_executable(${target_name} ${source_file})
    target_link_libraries(${target_name} PRIVATE nes::core)
    target_compile_options(${target_name} PRIVATE -Wall -Wextra -Wpedantic -Werror)
endfunction()

nes_add_example(minimal_counter       minimal_counter.cpp)
nes_add_example(trading_middle_office trading_middle_office.cpp)
