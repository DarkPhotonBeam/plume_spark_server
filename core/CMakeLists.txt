find_package(Parquet CONFIG REQUIRED)

include(cmake/PlumeDeps.cmake)
include(cmake/SparkSqlGrammar.cmake)   # -> plume_spark_sql_grammar

add_library(plume_spark_core
        src/service.cpp
        src/service/compile.cpp
        src/service/dandelion.cpp
        src/service/execute_plan.cpp
        src/service/analyze_plan.cpp
        src/session_manager.cpp
        src/config_defaults.cpp
        src/ast_builder.cpp
        src/parser/builder.cpp
        src/parser/translations.cpp
        src/util/uuid.cpp
        src/util/plan_format.cpp
        src/ast/relation.cpp
        src/ast/format.cpp
        src/ast/expr_util.cpp
        src/optimizer/filter_pushdown.cpp
        src/optimizer/prune_columns.cpp
        src/catalog/parquet.cpp
        src/catalog/csv.cpp
        src/catalog/data_source.cpp
        src/catalog/local.cpp
        src/types/coercion.cpp
        src/types/spark_types.cpp
        src/util/show_string.cpp
        src/sql/parse_driver.cpp
        src/sql/plan_builder.cpp
        src/sql/literals.cpp
)
add_library(plume_spark::core ALIAS plume_spark_core)

target_include_directories(plume_spark_core
        PUBLIC "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>"
)

target_link_libraries(plume_spark_core PUBLIC plume_spark::proto absl::status absl::statusor absl::strings absl::function_ref PRIVATE Arrow::arrow_static spdlog::spdlog Parquet::parquet_static plume cpr::cpr plume_spark_sql_grammar)
add_dependencies(plume_spark_core plume_spark_sql_grammar_gen)   # generated parser headers before compiling

# DuckDB's core_functions extension (avg, sum, ...) is statically linked but only usable once
# registered; without it the SQL binder fails with "Scalar Function avg is not in the catalog".
# plume registers it via a static initializer in glue_core_functions.cpp, which is not part of
# the plume library. Inside a static library the unreferenced initializer would be dropped by the
# linker, so its object file goes directly on the link line of every executable using
# plume_spark_core.
add_library(plume_spark_duckdb_glue OBJECT ${PLUME_DIR}/core/src/duckdb/glue_core_functions.cpp)
target_link_libraries(plume_spark_duckdb_glue PRIVATE plume_duckdb)
target_sources(plume_spark_core INTERFACE $<TARGET_OBJECTS:plume_spark_duckdb_glue>)
