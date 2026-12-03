#include <gtest/gtest.h>

#include "plume_spark/types/coercion.hpp"

namespace {
    using plume_spark::types::DataType;
    using plume_spark::types::wider_type;

    void expect_wider(const DataType &a, const DataType &b, const DataType &want) {
        auto got = wider_type(a, b);
        ASSERT_TRUE(got.has_value());
        EXPECT_EQ(*got, want);
        auto flipped = wider_type(b, a); // symmetric
        ASSERT_TRUE(flipped.has_value());
        EXPECT_EQ(*flipped, want);
    }

    TEST(WiderType, EqualTypes) {
        expect_wider(DataType::string(), DataType::string(), DataType::string());
        expect_wider(DataType::decimal(10, 2), DataType::decimal(10, 2), DataType::decimal(10, 2));
    }

    TEST(WiderType, NullFitsAnything) {
        expect_wider(DataType::null(), DataType::int32(), DataType::int32());
        expect_wider(DataType::null(), DataType::string(), DataType::string());
        expect_wider(DataType::null(), DataType::null(), DataType::null());
    }

    TEST(WiderType, NumericPrecedence) {
        expect_wider(DataType::int8(), DataType::int16(), DataType::int16());
        expect_wider(DataType::int32(), DataType::int64(), DataType::int64());
        expect_wider(DataType::int64(), DataType::float32(), DataType::float32());
        expect_wider(DataType::float32(), DataType::float64(), DataType::float64());
    }

    TEST(WiderType, Decimals) {
        // scale = max(2, 4) = 4, integer digits = max(8, 3) = 8
        expect_wider(DataType::decimal(10, 2), DataType::decimal(7, 4), DataType::decimal(12, 4));
        // int32 counts as decimal(10, 0)
        expect_wider(DataType::decimal(5, 2), DataType::int32(), DataType::decimal(12, 2));
        expect_wider(DataType::decimal(5, 2), DataType::int64(), DataType::decimal(22, 2));
        // bounded to precision 38
        expect_wider(DataType::decimal(38, 10), DataType::decimal(38, 0), DataType::decimal(38, 10));
        // floats win over decimals
        expect_wider(DataType::decimal(10, 2), DataType::float32(), DataType::float64());
    }

    TEST(WiderType, DatesAndTimestamps) {
        expect_wider(DataType::date(), DataType::timestamp(), DataType::timestamp());
        expect_wider(DataType::date(), DataType::timestamp_ntz(), DataType::timestamp_ntz());
        expect_wider(DataType::timestamp_ntz(), DataType::timestamp(), DataType::timestamp());
    }

    TEST(WiderType, NoCommonType) {
        EXPECT_FALSE(wider_type(DataType::string(), DataType::int32()).has_value());
        EXPECT_FALSE(wider_type(DataType::boolean(), DataType::int32()).has_value());
        EXPECT_FALSE(wider_type(DataType::date(), DataType::int64()).has_value());
        EXPECT_FALSE(wider_type(DataType::decimal(10, 2), DataType::string()).has_value());
    }

    TEST(WiderType, ManyTypes) {
        const DataType ts[] = {DataType::null(), DataType::int16(), DataType::decimal(5, 3)};
        auto got = wider_type(ts);
        ASSERT_TRUE(got.has_value());
        EXPECT_EQ(*got, DataType::decimal(8, 3));

        const DataType bad[] = {DataType::int32(), DataType::string()};
        EXPECT_FALSE(wider_type(bad).has_value());
        EXPECT_FALSE(wider_type(std::span<const DataType>{}).has_value());
    }
}
