#pragma once
#include <string>
#include <span>
#include <absl/status/statusor.h>
#include "plume_spark/ast/expression.hpp"
#include "plume_spark/ast/relation.hpp"
#include "plume_spark/sql/parser_options.hpp"
#include "plume_spark/temp_views.hpp"

#include "spark/connect/relations.pb.h"


namespace plume_spark::plan {
    class SqlAggregate;   // plume_spark/sql_aggregate.proto
}

namespace plume_spark {


    struct Scope {
        std::span<const ast::OutputColumn> cols;
        std::span<const ast::Relation *const> inputs;

        absl::StatusOr<const ast::OutputColumn *> lookup(std::span<const std::string> parts) const;
        absl::StatusOr<const ast::OutputColumn *> lookup(std::span<const std::string> parts, int64_t plan_id) const;
    };



    class AstBuilder {
    public:
        // `fetcher_threads`: threads plume's resolver reads file metadata of read sources with;
        // `sql_options`: how SQL relations (spark.sql()) are parsed;
        // `temp_views`: the session's temporary views, which table names refer to (none if null)
        explicit AstBuilder(const size_t fetcher_threads = catalog::kDefaultFetcherThreads,
                            sql::SqlParserOptions sql_options = {},
                            std::shared_ptr<const TempViews> temp_views = nullptr)
            : fetcher_threads_(fetcher_threads), sql_options_(sql_options), temp_views_(std::move(temp_views)) {}

        [[nodiscard]] absl::StatusOr<ast::RelPtr> build(const ::spark::connect::Relation &root);

    private:
        absl::StatusOr<ast::RelPtr> build_rel(const ::spark::connect::Relation &rel);

        absl::StatusOr<ast::RelPtr> build_using_join(ast::RelPtr left, ast::RelPtr right, ast::JoinType type,
                                                     const google::protobuf::RepeatedPtrField<std::string> &using_columns,
                                                     std::optional<int64_t> plan_id);

        absl::StatusOr<ast::ExprPtr> build_expr(const ::spark::connect::Expression &exp, const Scope &scope);
        static absl::StatusOr<ast::ExprPtr> build_lit(const ::spark::connect::Expression_Literal &lit);

        absl::StatusOr<ast::AggCall> build_agg_expr(const ::spark::connect::Expression &exp, const Scope &scope);

        // an aggregating SQL query block (SELECT ... GROUP BY ... HAVING ... ORDER BY), from the SQL translator
        struct SqlAggregation;
        absl::StatusOr<ast::RelPtr> build_sql_aggregate(const plan::SqlAggregate &query, std::optional<int64_t> plan_id);

        // the temporary view `nt` names, if it names one
        std::optional<absl::StatusOr<ast::RelPtr>> build_temp_view(const ::spark::connect::Read_NamedTable &nt,
                                                                   std::optional<int64_t> plan_id);

        absl::StatusOr<std::vector<ast::OutputColumn>> generate_columns(const catalog::DataSource &src);

        ast::ColumnId fresh_id() {
            return ast::ColumnId{next_id_++};
        }

        uint64_t next_id_ = 0;
        size_t fetcher_threads_;
        sql::SqlParserOptions sql_options_;
        std::shared_ptr<const TempViews> temp_views_;   // while a view is built: the views it was created with
    };
}
