#include <gtest/gtest.h>

#include <vector>

#include "plume_spark/types/spark_types.hpp"

namespace {
    using plume_spark::ast::ColumnId;
    using plume_spark::ast::OutputColumn;
    using plume_spark::types::DataType;
    namespace pt = plume_spark::types;

    OutputColumn column(std::string name, DataType type, const bool nullable) {
        return OutputColumn{.id = ColumnId{0}, .name = std::move(name), .qualifier = "", .type = std::move(type), .nullable = nullable};
    }

    TEST(SparkTypes, TypeNames) {
        EXPECT_EQ(pt::type_name(DataType::int32()), "integer");
        EXPECT_EQ(pt::type_name(DataType::int64()), "long");
        EXPECT_EQ(pt::type_name(DataType::int8()), "byte");
        EXPECT_EQ(pt::type_name(DataType::null()), "void");
        EXPECT_EQ(pt::type_name(DataType::decimal(10, 2)), "decimal(10,2)");
        EXPECT_EQ(pt::type_name(DataType::timestamp_ntz()), "timestamp_ntz");
    }

    TEST(SparkTypes, SimpleStrings) {
        EXPECT_EQ(pt::simple_string(DataType::int32()), "int");
        EXPECT_EQ(pt::simple_string(DataType::int64()), "bigint");
        EXPECT_EQ(pt::simple_string(DataType::int16()), "smallint");
        EXPECT_EQ(pt::simple_string(DataType::float64()), "double");
        EXPECT_EQ(pt::simple_string(DataType::decimal(38, 0)), "decimal(38,0)");
    }

    TEST(SparkTypes, ToProto) {
        auto i = pt::to_proto(DataType::int32());
        ASSERT_TRUE(i.ok());
        EXPECT_TRUE(i->has_integer());

        auto d = pt::to_proto(DataType::decimal(12, 3));
        ASSERT_TRUE(d.ok());
        ASSERT_TRUE(d->has_decimal());
        EXPECT_EQ(d->decimal().precision(), 12);
        EXPECT_EQ(d->decimal().scale(), 3);

        auto ts = pt::to_proto(DataType::timestamp());
        ASSERT_TRUE(ts.ok());
        EXPECT_TRUE(ts->has_timestamp());
    }

    TEST(SparkTypes, SchemaToProto) {
        const std::vector<OutputColumn> cols = {
            column("id", DataType::int64(), false),
            column("name", DataType::string(), true),
        };
        auto s = pt::schema_to_proto(cols);
        ASSERT_TRUE(s.ok());
        ASSERT_TRUE(s->has_struct_());
        ASSERT_EQ(s->struct_().fields_size(), 2);
        EXPECT_EQ(s->struct_().fields(0).name(), "id");
        EXPECT_TRUE(s->struct_().fields(0).data_type().has_long_());
        EXPECT_FALSE(s->struct_().fields(0).nullable());
        EXPECT_EQ(s->struct_().fields(1).name(), "name");
        EXPECT_TRUE(s->struct_().fields(1).data_type().has_string());
        EXPECT_TRUE(s->struct_().fields(1).nullable());
    }

    TEST(SparkTypes, TreeString) {
        const std::vector<OutputColumn> cols = {
            column("customer_id", DataType::int32(), true),
            column("amount", DataType::decimal(10, 2), false),
        };
        EXPECT_EQ(pt::tree_string(cols, std::nullopt),
                  "root\n"
                  " |-- customer_id: integer (nullable = true)\n"
                  " |-- amount: decimal(10,2) (nullable = false)\n");
        EXPECT_EQ(pt::tree_string({}, std::nullopt), "root\n");
    }
}
