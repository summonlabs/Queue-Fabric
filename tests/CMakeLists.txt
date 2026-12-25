add_executable(qf_tests
  support/test_framework.cpp
  support/fixture.cpp
  test_foundation.cpp
  test_lifecycle.cpp
  test_governance.cpp
  test_durability.cpp
  test_adversarial.cpp
  test_concurrency.cpp
  test_property.cpp
  test_multiprocess.cpp
  test_main.cpp)
target_include_directories(qf_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
qf_apply_strict(qf_tests)
target_link_libraries(qf_tests PRIVATE qf::queue_fabric)

# No test timeouts are configured anywhere in this project: tests run to
# completion and a hang is treated as a defect rather than masked.
add_test(NAME qf_tests COMMAND qf_tests)

# One case for each documented promise that was once broken.
foreach(part storage network mutation governance)
  add_executable(qf_contract_${part}
    support/test_framework.cpp
    support/fixture.cpp
    test_contract_${part}.cpp
    test_main.cpp)
  target_include_directories(qf_contract_${part} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
  qf_apply_strict(qf_contract_${part})
  target_link_libraries(qf_contract_${part} PRIVATE qf::queue_fabric)
  if(QF_BUILD_TOOLS)
    add_dependencies(qf_contract_${part} qf_coordinator qf_worker)
  endif()
  if(QF_BUILD_BENCHMARKS)
    target_compile_definitions(qf_contract_${part} PRIVATE QF_BENCH_BINARY="$<TARGET_FILE:qf_bench>")
    add_dependencies(qf_contract_${part} qf_bench)
  endif()
  add_test(NAME qf_contract_${part} COMMAND qf_contract_${part})
endforeach()
