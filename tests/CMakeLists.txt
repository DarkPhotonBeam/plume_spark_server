find_package(GTest CONFIG REQUIRED)
find_package(Parquet CONFIG REQUIRED)

add_executable(plume_spark_tests src/service_test.cpp src/coercion_test.cpp src/spark_types_test.cpp src/show_string_test.cpp src/data_source_test.cpp src/compile_config_test.cpp src/sql_ast_test.cpp)
target_link_libraries(plume_spark_tests PRIVATE plume_spark::core Arrow::arrow_static Parquet::parquet_static plume GTest::gtest_main) # data_type.hpp includes Arrow headers

# The SQL parser's tests link only the parser library, without core and plume.
add_executable(plume_spark_sql_tests src/sql_parser_test.cpp src/sql_plan_builder_test.cpp)
target_link_libraries(plume_spark_sql_tests PRIVATE plume_spark::sql GTest::gtest_main)
target_compile_definitions(plume_spark_sql_tests PRIVATE PLUME_SPARK_TEST_SQL_DIR="${CMAKE_CURRENT_SOURCE_DIR}/data/sql")
include(GoogleTest)
gtest_discover_tests(plume_spark_tests)
gtest_discover_tests(plume_spark_sql_tests)