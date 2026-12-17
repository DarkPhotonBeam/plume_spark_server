# Generates the C++ lexer and parser from Spark's SQL grammar (core/grammar, adapted from Spark by
# scripts/fetch_grammar.py) with ANTLR, and builds them with their hand-written base classes as the static library
# plume_spark_sql_grammar. Needs Java at build time; the ANTLR tool jar is downloaded once at configure time.

find_package(Java 11 COMPONENTS Runtime REQUIRED)
find_package(antlr4-runtime CONFIG REQUIRED)   # vcpkg port antlr4

# The tool must match the C++ runtime from vcpkg (vcpkg.json baseline: antlr4 4.13.2).
set(PLUME_SPARK_ANTLR_VERSION 4.13.2)
set(PLUME_SPARK_ANTLR_JAR_SHA256 eae2dfa119a64327444672aff63e9ec35a20180dc5b8090b7a6ab85125df4d76)
if(DEFINED ANTLR_VERSION AND NOT ANTLR_VERSION VERSION_EQUAL PLUME_SPARK_ANTLR_VERSION)
    message(FATAL_ERROR "ANTLR C++ runtime is ${ANTLR_VERSION}, but the tool is pinned to "
                        "${PLUME_SPARK_ANTLR_VERSION}: update PLUME_SPARK_ANTLR_VERSION and the jar's hash")
endif()

set(PLUME_SPARK_ANTLR_JAR "" CACHE FILEPATH
    "ANTLR ${PLUME_SPARK_ANTLR_VERSION} complete jar; empty = download it from Maven Central")
if(PLUME_SPARK_ANTLR_JAR)
    set(_antlr_jar ${PLUME_SPARK_ANTLR_JAR})
else()
    set(_antlr_jar ${CMAKE_BINARY_DIR}/antlr/antlr4-${PLUME_SPARK_ANTLR_VERSION}-complete.jar)
    if(NOT EXISTS ${_antlr_jar})
        message(STATUS "Downloading ANTLR ${PLUME_SPARK_ANTLR_VERSION}")
        file(DOWNLOAD
             https://repo1.maven.org/maven2/org/antlr/antlr4/${PLUME_SPARK_ANTLR_VERSION}/antlr4-${PLUME_SPARK_ANTLR_VERSION}-complete.jar
             ${_antlr_jar}
             EXPECTED_HASH SHA256=${PLUME_SPARK_ANTLR_JAR_SHA256}
             TLS_VERIFY ON)
    endif()
endif()

set(_grammar_dir ${CMAKE_CURRENT_SOURCE_DIR}/grammar)
set(_support_dir ${CMAKE_CURRENT_SOURCE_DIR}/src/sql/grammar_support)
set(_gen_dir ${CMAKE_CURRENT_BINARY_DIR}/sql_grammar)
set(_gen_sources ${_gen_dir}/SqlBaseLexer.cpp ${_gen_dir}/SqlBaseParser.cpp)
set(_gen_headers ${_gen_dir}/SqlBaseLexer.h ${_gen_dir}/SqlBaseParser.h)

# Two runs, as lexer and parser derive from different base classes (-DsuperClass). The parser's tokenVocab is the
# lexer's .tokens file from the first run (-lib). The generated code goes in namespace plume_spark::sql::gen.
set(_antlr ${Java_JAVA_EXECUTABLE} -jar ${_antlr_jar} -Dlanguage=Cpp -no-listener -no-visitor
    -package plume_spark::sql::gen -Xexact-output-dir -o ${_gen_dir})
add_custom_command(
        OUTPUT ${_gen_sources} ${_gen_headers}
        COMMAND ${_antlr} -DsuperClass=SqlBaseLexerBase ${_grammar_dir}/SqlBaseLexer.g4
        COMMAND ${_antlr} -DsuperClass=SqlBaseParserBase -lib ${_gen_dir} ${_grammar_dir}/SqlBaseParser.g4
        DEPENDS ${_grammar_dir}/SqlBaseLexer.g4 ${_grammar_dir}/SqlBaseParser.g4 ${_antlr_jar}
        COMMENT "Generating the Spark SQL parser with ANTLR ${PLUME_SPARK_ANTLR_VERSION}"
        VERBATIM)
add_custom_target(plume_spark_sql_grammar_gen DEPENDS ${_gen_sources} ${_gen_headers})

add_library(plume_spark_sql_grammar STATIC
        ${_gen_sources} ${_gen_headers}
        ${_support_dir}/SqlBaseParserBase.cpp)
add_dependencies(plume_spark_sql_grammar plume_spark_sql_grammar_gen)
target_include_directories(plume_spark_sql_grammar PUBLIC
        ${_gen_dir} ${_support_dir} ${CMAKE_CURRENT_SOURCE_DIR}/include)
if(TARGET antlr4_static)
    target_link_libraries(plume_spark_sql_grammar PUBLIC antlr4_static)
else()
    target_link_libraries(plume_spark_sql_grammar PUBLIC antlr4_shared)
endif()
if(DEFINED ANTLR4_INCLUDE_DIR)   # the runtime's targets don't always carry its include directory
    target_include_directories(plume_spark_sql_grammar PUBLIC ${ANTLR4_INCLUDE_DIR})
endif()
# The generated parser is several MB of code: no warnings for it, and optimized even in Debug builds, as an
# unoptimized ANTLR parser is very slow.
set_source_files_properties(${_gen_sources} PROPERTIES COMPILE_OPTIONS "-w;-O2")
