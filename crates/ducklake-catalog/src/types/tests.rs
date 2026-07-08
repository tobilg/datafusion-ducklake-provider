use super::*;

#[test]
fn parses_ducklake_v1_primitives_and_logical_types() {
    let cases = [
        ("boolean", DuckLakeType::Boolean),
        ("int8", DuckLakeType::Int8),
        ("int16", DuckLakeType::Int16),
        ("int32", DuckLakeType::Int32),
        ("int64", DuckLakeType::Int64),
        ("int128", DuckLakeType::Int128),
        ("uint8", DuckLakeType::UInt8),
        ("uint16", DuckLakeType::UInt16),
        ("uint32", DuckLakeType::UInt32),
        ("uint64", DuckLakeType::UInt64),
        ("uint128", DuckLakeType::UInt128),
        ("float32", DuckLakeType::Float32),
        ("float64", DuckLakeType::Float64),
        ("time", DuckLakeType::Time),
        ("time_ns", DuckLakeType::TimeNs),
        ("date", DuckLakeType::Date),
        ("timestamp", DuckLakeType::Timestamp),
        ("timestamp_us", DuckLakeType::TimestampUs),
        ("timestamp_ms", DuckLakeType::TimestampMs),
        ("timestamp_ns", DuckLakeType::TimestampNs),
        ("timestamp_s", DuckLakeType::TimestampS),
        ("timestamptz", DuckLakeType::TimestampTz),
        ("timetz", DuckLakeType::TimeTz),
        ("interval", DuckLakeType::Interval),
        ("varchar", DuckLakeType::Varchar),
        ("blob", DuckLakeType::Blob),
        ("uuid", DuckLakeType::Uuid),
        ("struct", DuckLakeType::Struct),
        ("map", DuckLakeType::Map),
        ("list", DuckLakeType::List),
        ("json", DuckLakeType::Json),
        ("variant", DuckLakeType::Variant),
        ("geometry", DuckLakeType::Geometry),
        ("unknown", DuckLakeType::Unknown),
    ];

    for (raw, expected) in cases {
        assert_eq!(DuckLakeType::parse(raw).unwrap(), expected);
    }
}

#[test]
fn decimal_promotion_preserves_integer_digits_and_scale() {
    assert!(
        DuckLakeType::Decimal { width: 9, scale: 3 }
            .is_valid_promotion_from(&DuckLakeType::Decimal { width: 4, scale: 1 })
    );
    assert!(
        DuckLakeType::Decimal {
            width: 18,
            scale: 7
        }
        .is_valid_promotion_from(&DuckLakeType::Decimal { width: 9, scale: 3 })
    );
    assert!(
        !DuckLakeType::Decimal { width: 4, scale: 1 }
            .is_valid_promotion_from(&DuckLakeType::Decimal { width: 9, scale: 3 })
    );
    assert!(
        !DuckLakeType::Decimal { width: 9, scale: 1 }
            .is_valid_promotion_from(&DuckLakeType::Decimal { width: 9, scale: 3 })
    );
}

#[test]
fn parses_decimal_with_width_and_scale() {
    assert_eq!(
        DuckLakeType::parse("decimal(18,3)").unwrap(),
        DuckLakeType::Decimal {
            width: 18,
            scale: 3
        }
    );
    assert!(DuckLakeType::parse("decimal(3,18)").is_err());
}

#[test]
fn rejects_decimal_widths_outside_arrow_bounds() {
    assert!(DuckLakeType::parse("decimal(0,0)").is_err());
    assert!(DuckLakeType::parse("decimal(77,0)").is_err());
    assert!(DuckLakeType::parse("decimal(255,10)").is_err());
    assert_eq!(
        DuckLakeType::parse("decimal(1,0)").unwrap(),
        DuckLakeType::Decimal { width: 1, scale: 0 }
    );
    assert_eq!(
        DuckLakeType::parse("decimal(38,38)").unwrap(),
        DuckLakeType::Decimal {
            width: 38,
            scale: 38
        }
    );
    assert_eq!(
        DuckLakeType::parse("decimal(76,2)").unwrap(),
        DuckLakeType::Decimal {
            width: 76,
            scale: 2
        }
    );
}

#[test]
fn validates_v1_lossless_promotions() {
    assert!(is_valid_promotion("int8", "int64"));
    assert!(is_valid_promotion("int8", "int128"));
    assert!(is_valid_promotion("uint16", "uint64"));
    assert!(is_valid_promotion("uint16", "int32"));
    assert!(is_valid_promotion("uint64", "int128"));
    assert!(is_valid_promotion("uint64", "uint128"));
    assert!(is_valid_promotion("float32", "float64"));
    assert!(is_valid_promotion("varchar", "json"));
    assert!(is_valid_promotion("timestamp", "timestamptz"));
    assert!(is_valid_promotion("timestamp_us", "timestamptz"));
    assert!(!is_valid_promotion("int64", "int32"));
    assert!(!is_valid_promotion("int32", "uint32"));
    assert!(!is_valid_promotion("uint32", "int32"));
    assert!(!is_valid_promotion("uint128", "int128"));
    assert!(!is_valid_promotion("varchar", "int64"));
    assert!(!is_valid_promotion("timestamp_s", "timestamptz"));
    assert!(!is_valid_promotion("timestamp_ms", "timestamptz"));
    assert!(!is_valid_promotion("timestamp_ns", "timestamptz"));
    assert!(!is_valid_promotion("blob", "geometry"));
}

#[test]
fn validates_duckdb_external_file_timestamp_casts() {
    for target in ["timestamp_s", "timestamp_ms", "timestamp", "timestamp_us"] {
        assert!(is_valid_file_read_cast("timestamp_s", target));
        assert!(is_valid_file_read_cast("timestamp_ms", target));
        assert!(is_valid_file_read_cast("timestamp", target));
        assert!(is_valid_file_read_cast("timestamp_us", target));
    }

    assert!(!is_valid_file_read_cast("timestamp_ns", "timestamp_s"));
    assert!(!is_valid_file_read_cast("timestamp_ns", "timestamp_ms"));
    assert!(is_valid_file_read_cast("timestamp_ns", "timestamp"));
    assert!(is_valid_file_read_cast("timestamp_ns", "timestamp_us"));
    assert!(is_valid_file_read_cast("timestamp_s", "timestamp_ns"));
    assert!(is_valid_file_read_cast("timestamp_ms", "timestamp_ns"));
    assert!(is_valid_file_read_cast("timestamp", "timestamp_ns"));
    assert!(is_valid_file_read_cast("timestamp_us", "timestamp_ns"));
    assert!(is_valid_file_read_cast("timestamp_ns", "timestamp_ns"));
    assert!(!is_valid_file_read_cast("timestamptz", "timestamp"));
    assert!(is_valid_file_read_cast("timestamp", "timestamptz"));
    assert!(is_valid_file_read_cast("timestamp_us", "timestamptz"));
    assert!(is_valid_file_read_cast("blob", "geometry"));
    assert!(!is_valid_file_read_cast("geometry", "blob"));
    assert!(is_valid_file_read_cast("blob", "variant"));
    assert!(!is_valid_file_read_cast("variant", "blob"));
}
