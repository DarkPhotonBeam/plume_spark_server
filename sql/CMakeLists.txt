# The Spark SQL parser: translates SQL text into unresolved Spark Connect plans. It must not depend on core or plume.
include(cmake/SparkSqlGrammar.cmake)   # -> plume_spark_sql_grammar

add_library(plume_spark_sql STATIC
        src/parse_driver.cpp
        src/plan_builder.cpp
        src/literals.cpp
)
add_library(plume_spark::sql ALIAS plume_spark_sql)

target_include_directories(plume_spark_sql
        PUBLIC "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>"
)

target_link_libraries(plume_spark_sql PUBLIC plume_spark::proto absl::status absl::statusor absl::strings PRIVATE plume_spark_sql_grammar)
add_dependencies(plume_spark_sql plume_spark_sql_grammar_gen)   # generated parser headers before compiling
