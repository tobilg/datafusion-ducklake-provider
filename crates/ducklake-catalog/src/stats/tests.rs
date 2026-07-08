use super::*;

#[test]
fn parses_numeric_stats_as_values_not_strings() {
    let ty = DuckLakeType::Int64;
    let two = StatsValue::parse_for_type(&ty, "2").unwrap();
    let eleven = StatsValue::parse_for_type(&ty, "11").unwrap();

    assert_eq!(two.partial_cmp_same_kind(&eleven), Some(Ordering::Less));
}

#[test]
fn parses_boolean_stats_from_spec_and_duckdb_text_forms() {
    let ty = DuckLakeType::Boolean;

    assert_eq!(
        StatsValue::parse_for_type(&ty, "0").unwrap(),
        StatsValue::Bool(false)
    );
    assert_eq!(
        StatsValue::parse_for_type(&ty, "1").unwrap(),
        StatsValue::Bool(true)
    );
    assert_eq!(
        StatsValue::parse_for_type(&ty, "false").unwrap(),
        StatsValue::Bool(false)
    );
    assert_eq!(
        StatsValue::parse_for_type(&ty, "true").unwrap(),
        StatsValue::Bool(true)
    );
}

#[test]
fn parses_temporal_stats_to_ordered_values() {
    let ty = DuckLakeType::Date;
    let neg_inf = StatsValue::parse_for_type(&ty, "-infinity").unwrap();
    let jan = StatsValue::parse_for_type(&ty, "2026-01-01").unwrap();
    let feb = StatsValue::parse_for_type(&ty, "2026-02-01").unwrap();
    let pos_inf = StatsValue::parse_for_type(&ty, "infinity").unwrap();
    assert_eq!(neg_inf.partial_cmp_same_kind(&jan), Some(Ordering::Less));
    assert_eq!(jan.partial_cmp_same_kind(&feb), Some(Ordering::Less));
    assert_eq!(pos_inf.partial_cmp_same_kind(&feb), Some(Ordering::Greater));

    let ty = DuckLakeType::TimestampTz;
    let neg_inf = StatsValue::parse_for_type(&ty, "-infinity").unwrap();
    let utc = StatsValue::parse_for_type(&ty, "2026-01-01 00:00:00+00").unwrap();
    let cet = StatsValue::parse_for_type(&ty, "2026-01-01 01:00:00+01").unwrap();
    let pos_inf = StatsValue::parse_for_type(&ty, "infinity").unwrap();
    assert_eq!(neg_inf.partial_cmp_same_kind(&utc), Some(Ordering::Less));
    assert_eq!(utc.partial_cmp_same_kind(&cet), Some(Ordering::Equal));
    assert_eq!(pos_inf.partial_cmp_same_kind(&cet), Some(Ordering::Greater));
}

#[test]
fn refuses_timetz_stats_so_pruning_degrades_to_unknown() {
    assert!(matches!(
        StatsValue::parse_for_type(&DuckLakeType::TimeTz, "11:30:00+05:30"),
        Err(StatsParseError::UnsupportedType(_))
    ));
    assert!(matches!(
        StatsValue::parse_for_type(&DuckLakeType::TimeTz, "11:30:00"),
        Err(StatsParseError::UnsupportedType(_))
    ));
}

#[test]
fn parses_wide_year_and_bc_dates() {
    let ty = DuckLakeType::Date;
    let wide = StatsValue::parse_for_type(&ty, "10000-01-01").unwrap();
    let modern = StatsValue::parse_for_type(&ty, "2026-01-01").unwrap();
    assert_eq!(modern.partial_cmp_same_kind(&wide), Some(Ordering::Less));

    let bc = StatsValue::parse_for_type(&ty, "0044-03-15 (BC)").unwrap();
    let ad = StatsValue::parse_for_type(&ty, "0044-03-15").unwrap();
    assert_eq!(bc.partial_cmp_same_kind(&ad), Some(Ordering::Less));
    // 1 BC is astronomical year 0, i.e. the day before 0001-01-01.
    let last_bc_day = StatsValue::parse_for_type(&ty, "0001-12-31 (BC)").unwrap();
    let first_ad_day = StatsValue::parse_for_type(&ty, "0001-01-01").unwrap();
    assert_eq!(
        (last_bc_day, first_ad_day),
        (StatsValue::DateDays(-719163), StatsValue::DateDays(-719162))
    );

    assert!(StatsValue::parse_for_type(&ty, "2026-01").is_err());
    assert!(StatsValue::parse_for_type(&ty, "2026-01-01 trailing").is_err());
}

#[test]
fn parses_wide_year_and_bc_timestamps() {
    let ty = DuckLakeType::Timestamp;
    let wide = StatsValue::parse_for_type(&ty, "10000-01-01 00:00:00").unwrap();
    let modern = StatsValue::parse_for_type(&ty, "2026-01-01 00:00:00").unwrap();
    assert_eq!(modern.partial_cmp_same_kind(&wide), Some(Ordering::Less));

    let bc = StatsValue::parse_for_type(&ty, "0044-03-15 (BC) 12:00:00").unwrap();
    let ad = StatsValue::parse_for_type(&ty, "0044-03-15 12:00:00").unwrap();
    assert_eq!(bc.partial_cmp_same_kind(&ad), Some(Ordering::Less));

    assert!(StatsValue::parse_for_type(&ty, "2026-01-01").is_err());
}

#[test]
fn parses_interval_stats_and_compares_unambiguous_values() {
    let ty = DuckLakeType::Interval;

    assert_eq!(
        StatsValue::parse_for_type(&ty, "1 year 2 months").unwrap(),
        StatsValue::Interval {
            months: 14,
            days: 0,
            nanoseconds: 0,
        }
    );
    assert_eq!(
        StatsValue::parse_for_type(&ty, "1 mon 2 days 00:00:03.004005").unwrap(),
        StatsValue::Interval {
            months: 1,
            days: 2,
            nanoseconds: 3_004_005_000,
        }
    );
    assert_eq!(
        StatsValue::parse_for_type(&ty, "4005 microseconds").unwrap(),
        StatsValue::Interval {
            months: 0,
            days: 0,
            nanoseconds: 4_005_000,
        }
    );

    let one_day = StatsValue::parse_for_type(&ty, "1 day").unwrap();
    let three_days = StatsValue::parse_for_type(&ty, "3 days").unwrap();
    assert_eq!(
        one_day.partial_cmp_same_kind(&three_days),
        Some(Ordering::Less)
    );

    let one_month = StatsValue::parse_for_type(&ty, "1 month").unwrap();
    assert_eq!(one_month.partial_cmp_same_kind(&three_days), None);
}

#[test]
fn parses_decimal_blob_and_uuid_stats() {
    let decimal = StatsValue::parse_for_type(
        &DuckLakeType::Decimal {
            width: 18,
            scale: 2,
        },
        "12.30",
    )
    .unwrap();
    assert_eq!(
        decimal,
        StatsValue::Decimal {
            unscaled: 1230,
            scale: 2
        }
    );

    assert_eq!(
        StatsValue::parse_for_type(&DuckLakeType::Blob, "0aff").unwrap(),
        StatsValue::Bytes(vec![0x0a, 0xff])
    );
    assert!(
        StatsValue::parse_for_type(&DuckLakeType::Uuid, "00112233-4455-6677-8899-aabbccddeeff")
            .is_ok()
    );
}

#[test]
fn parses_and_compares_wide_decimal_stats() {
    let ty = DuckLakeType::Decimal {
        width: 50,
        scale: 2,
    };
    let small =
        StatsValue::parse_for_type(&ty, "123456789012345678901234567890123456789.12").unwrap();
    let large =
        StatsValue::parse_for_type(&ty, "123456789012345678901234567890123456790.00").unwrap();
    assert_eq!(small.partial_cmp_same_kind(&large), Some(Ordering::Less));

    let negative = StatsValue::parse_for_type(&ty, "-2.00").unwrap();
    let more_negative = StatsValue::parse_for_type(&ty, "-10.00").unwrap();
    assert_eq!(
        more_negative.partial_cmp_same_kind(&negative),
        Some(Ordering::Less)
    );

    assert_eq!(
        StatsValue::decimal256_from_unscaled_str("-123456789012345678901234567890123", 2).unwrap(),
        StatsValue::Decimal256 {
            negative: true,
            digits: "123456789012345678901234567890123".to_string(),
            scale: 2,
        }
    );
}
