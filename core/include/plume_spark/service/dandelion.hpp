#pragma once
#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include <absl/status/statusor.h>
#include <arrow/record_batch.h>
#include <arrow/result.h>

#include "duckdb/main/connection.hpp"
#include "plume/dandelion/api.hpp"
#include "plume_spark/ast/common.hpp"

namespace plume_spark {
    // POSTs an invocation body to a Dandelion endpoint and returns the raw response body.
    absl::StatusOr<plume::dandelion::BinaryData> run_on_dandelion(const plume::dandelion::BinaryData &body,
                                                                  const std::string &url, // e.g. "http://localhost:8080/hot/matmul"
                                                                  std::chrono::milliseconds timeout);

    // Converts Dandelion's result sets into Arrow batches with Spark's types and nullability (`spark_cols`),
    // timestamps in `session_tz`. Always returns at least one (possibly empty) batch carrying the schema.
    arrow::Result<std::vector<std::shared_ptr<arrow::RecordBatch>>>
    to_record_batches(duckdb::Connection &con, plume::dandelion::DataSetVec &sets, const plume::Schema &out_schema,
                      const std::vector<ast::OutputColumn> &spark_cols, const std::string &session_tz);
} // namespace plume_spark
