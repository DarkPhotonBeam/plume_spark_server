#pragma once
#include <memory>
#include <string>
#include <vector>

#include <absl/status/statusor.h>
#include <arrow/record_batch.h>

namespace plume_spark::util {

    // Spark's Dataset.showString over query results, as DataFrame.show() prints it:
    //
    //   +---+-----+
    //   | id| name|
    //   +---+-----+
    //   |  1|Alice|
    //   +---+-----+
    //   only showing top 1 row        <- the footer, if any, ends without a newline
    //
    // `batches` should hold up to num_rows + 1 rows: the extra row only tells that there is more data.
    // truncate > 0 cuts cells longer than that (and right-aligns them), 0 keeps them whole (left-aligned).
    // Timestamps with a time zone are shown in that zone (the session's, see to_record_batches).
    absl::StatusOr<std::string> show_string(const std::vector<std::shared_ptr<arrow::RecordBatch>> &batches,
                                            int num_rows, int truncate, bool vertical);

    // The single-row, single-column ("show_string") batch Spark Connect answers a ShowString with.
    absl::StatusOr<std::shared_ptr<arrow::RecordBatch>> show_string_batch(std::string text);

}
