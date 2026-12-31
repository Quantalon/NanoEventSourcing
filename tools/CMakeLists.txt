add_executable(nes-ctl nes_ctl.cpp)
target_link_libraries(nes-ctl PRIVATE nes::core)
target_compile_options(nes-ctl PRIVATE -Wall -Wextra -Wpedantic -Werror)

install(TARGETS nes-ctl
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
