#include "plume_spark/config_defaults.hpp"

#include <map>

namespace plume_spark {
    namespace {
        const std::map<std::string, std::string, std::less<>> &defaults() {
            static const std::map<std::string, std::string, std::less<>> m = {
                {"spark.connect.session.planCompression.threshold", "-1"},
                {"spark.connect.session.planCompression.defaultAlgorithm", "NONE"},
                {"spark.sql.session.timeZone", "UTC"},
                // read by pyspark's createDataFrame (values as in Spark 4); data above the cache threshold is
                // sent as a CachedLocalRelation, which is not supported
                {"spark.sql.timestampType", "TIMESTAMP_LTZ"},
                {"spark.sql.session.localRelationCacheThreshold", "1048576"},
                {"spark.sql.session.localRelationSizeLimit", "3221225472"},
                {"spark.sql.session.localRelationChunkSizeRows", "10000"},
                {"spark.sql.session.localRelationChunkSizeBytes", "16777216"},
                {"spark.sql.session.localRelationBatchOfChunksSizeBytes", "1073741824"},
                {"spark.sql.execution.pandas.convertToArrowArraySafely", "true"},
                {"spark.sql.execution.pandas.inferPandasDictAsMap", "false"},
                {"spark.sql.pyspark.inferNestedDictAsStruct.enabled", "false"},
                {"spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled", "false"},
                {"spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled", "false"},
                {"spark.sql.execution.arrow.useLargeVarTypes", "false"},
                // read by the SQL parser (values as in Spark 4)
                {"spark.sql.ansi.enabled", "true"},
                {"spark.sql.ansi.enforceReservedKeywords", "false"},
                {"spark.sql.ansi.doubleQuotedIdentifiers", "false"},
                {"spark.sql.legacy.setopsPrecedence.enabled", "false"},
                {"spark.sql.legacy.exponentLiteralAsDecimal.enabled", "false"},
            };
            return m;
        }
    }

    const std::string *spark_config_default(const std::string_view key) {
        const auto it = defaults().find(key);
        return it == defaults().end() ? nullptr : &it->second;
    }
}
