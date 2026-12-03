#pragma once

#include <string>
#include <string_view>

namespace plume_spark {
    // Reported by AnalyzePlan's spark_version; matches the Spark Connect protos in proto/ (scripts/fetch_protos.sh).
    inline constexpr std::string_view kSparkVersion = "4.3.0";

    const std::string *spark_config_default(std::string_view key);
}