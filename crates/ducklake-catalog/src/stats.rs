use std::cmp::Ordering;

use crate::types::DuckLakeType;

const DATE_NEG_INFINITY_DAYS: i64 = i64::MIN;
const DATE_POS_INFINITY_DAYS: i64 = i64::MAX;
const TIMESTAMP_NEG_INFINITY_NANOS: i128 = i128::MIN;
const TIMESTAMP_POS_INFINITY_NANOS: i128 = i128::MAX;

#[derive(Debug, Clone, PartialEq)]
pub enum StatsValue {
    Bool(bool),
    Int(i128),
    UInt(u128),
    Float(f64),
    Decimal {
        unscaled: i128,
        scale: u8,
    },
    Decimal256 {
        negative: bool,
        digits: String,
        scale: u8,
    },
    DateDays(i64),
    TimeNanos(i128),
    TimestampNanos(i128),
    Interval {
        months: i32,
        days: i32,
        nanoseconds: i64,
    },
    String(String),
    Bytes(Vec<u8>),
    Uuid([u8; 16]),
}

impl StatsValue {
    pub fn parse_for_type(ty: &DuckLakeType, raw: &str) -> Result<Self, StatsParseError> {
        let value = raw.trim();
        match ty {
            DuckLakeType::Boolean => parse_bool(value).map(StatsValue::Bool),
            ty if ty.is_signed_integer() => {
                value.parse::<i128>().map(StatsValue::Int).map_err(|_| {
                    StatsParseError::InvalidValue {
                        ty: ty.canonical_name(),
                        raw: raw.to_string(),
                    }
                })
            }
            ty if ty.is_unsigned_integer() => {
                value.parse::<u128>().map(StatsValue::UInt).map_err(|_| {
                    StatsParseError::InvalidValue {
                        ty: ty.canonical_name(),
                        raw: raw.to_string(),
                    }
                })
            }
            ty if ty.is_float() => parse_float(value).map(StatsValue::Float),
            DuckLakeType::Decimal { width, scale } if *width <= 38 => parse_decimal(value, *scale)
                .map(|unscaled| StatsValue::Decimal {
                    unscaled,
                    scale: *scale,
                }),
            DuckLakeType::Decimal { scale, .. } => {
                parse_decimal_big(value, *scale).map(|(negative, digits)| StatsValue::Decimal256 {
                    negative,
                    digits,
                    scale: *scale,
                })
            }
            DuckLakeType::Date => parse_date_days(value).map(StatsValue::DateDays),
            DuckLakeType::Time | DuckLakeType::TimeNs => {
                parse_time_nanos(value).map(StatsValue::TimeNanos)
            }
            // timetz values carry a UTC offset and DuckDB orders them by their
            // UTC-normalized instant; parsing them as plain time-of-day would make
            // pruning disagree with that ordering, so refuse and let callers
            // degrade to "stats unknown".
            DuckLakeType::TimeTz => Err(StatsParseError::UnsupportedType(ty.canonical_name())),
            DuckLakeType::Timestamp
            | DuckLakeType::TimestampUs
            | DuckLakeType::TimestampMs
            | DuckLakeType::TimestampNs
            | DuckLakeType::TimestampS
            | DuckLakeType::TimestampTz => {
                parse_timestamp_nanos(value).map(StatsValue::TimestampNanos)
            }
            DuckLakeType::Interval => {
                parse_interval(value).map(|(months, days, nanoseconds)| StatsValue::Interval {
                    months,
                    days,
                    nanoseconds,
                })
            }
            DuckLakeType::Varchar | DuckLakeType::Json | DuckLakeType::Geometry => {
                Ok(StatsValue::String(raw.to_string()))
            }
            DuckLakeType::Blob => parse_hex_bytes(value).map(StatsValue::Bytes),
            DuckLakeType::Uuid => parse_uuid(value).map(StatsValue::Uuid),
            _ => Err(StatsParseError::UnsupportedType(ty.canonical_name())),
        }
    }

    pub fn decimal256_from_unscaled_str(raw: &str, scale: u8) -> Result<Self, StatsParseError> {
        parse_decimal_unscaled_big(raw, scale).map(|(negative, digits)| StatsValue::Decimal256 {
            negative,
            digits,
            scale,
        })
    }

    pub fn same_kind(&self, other: &StatsValue) -> bool {
        matches!(
            (self, other),
            (StatsValue::Bool(_), StatsValue::Bool(_))
                | (StatsValue::Int(_), StatsValue::Int(_))
                | (StatsValue::UInt(_), StatsValue::UInt(_))
                | (StatsValue::Float(_), StatsValue::Float(_))
                | (
                    StatsValue::Decimal { scale: _, .. },
                    StatsValue::Decimal { scale: _, .. }
                )
                | (StatsValue::Decimal256 { .. }, StatsValue::Decimal256 { .. })
                | (StatsValue::DateDays(_), StatsValue::DateDays(_))
                | (StatsValue::TimeNanos(_), StatsValue::TimeNanos(_))
                | (StatsValue::TimestampNanos(_), StatsValue::TimestampNanos(_))
                | (StatsValue::Interval { .. }, StatsValue::Interval { .. })
                | (StatsValue::String(_), StatsValue::String(_))
                | (StatsValue::Bytes(_), StatsValue::Bytes(_))
                | (StatsValue::Uuid(_), StatsValue::Uuid(_))
        )
    }

    pub fn partial_cmp_same_kind(&self, other: &StatsValue) -> Option<Ordering> {
        match (self, other) {
            (StatsValue::Bool(a), StatsValue::Bool(b)) => a.partial_cmp(b),
            (StatsValue::Int(a), StatsValue::Int(b)) => a.partial_cmp(b),
            (StatsValue::UInt(a), StatsValue::UInt(b)) => a.partial_cmp(b),
            (StatsValue::Float(a), StatsValue::Float(b)) => a.partial_cmp(b),
            (
                StatsValue::Decimal {
                    unscaled: a,
                    scale: a_scale,
                },
                StatsValue::Decimal {
                    unscaled: b,
                    scale: b_scale,
                },
            ) => {
                let (a, b) = align_decimal_scales(*a, *a_scale, *b, *b_scale)?;
                a.partial_cmp(&b)
            }
            (
                StatsValue::Decimal256 {
                    negative: a_negative,
                    digits: a_digits,
                    scale: a_scale,
                },
                StatsValue::Decimal256 {
                    negative: b_negative,
                    digits: b_digits,
                    scale: b_scale,
                },
            ) => Some(compare_decimal_big(
                *a_negative,
                a_digits,
                *a_scale,
                *b_negative,
                b_digits,
                *b_scale,
            )),
            (StatsValue::DateDays(a), StatsValue::DateDays(b)) => a.partial_cmp(b),
            (StatsValue::TimeNanos(a), StatsValue::TimeNanos(b)) => a.partial_cmp(b),
            (StatsValue::TimestampNanos(a), StatsValue::TimestampNanos(b)) => a.partial_cmp(b),
            (
                StatsValue::Interval {
                    months: a_months,
                    days: a_days,
                    nanoseconds: a_nanoseconds,
                },
                StatsValue::Interval {
                    months: b_months,
                    days: b_days,
                    nanoseconds: b_nanoseconds,
                },
            ) => compare_intervals(
                *a_months,
                *a_days,
                *a_nanoseconds,
                *b_months,
                *b_days,
                *b_nanoseconds,
            ),
            (StatsValue::String(a), StatsValue::String(b)) => a.partial_cmp(b),
            (StatsValue::Bytes(a), StatsValue::Bytes(b)) => a.partial_cmp(b),
            (StatsValue::Uuid(a), StatsValue::Uuid(b)) => a.partial_cmp(b),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StatsParseError {
    #[error("DuckLake stats for type {ty} cannot parse value {raw}")]
    InvalidValue { ty: String, raw: String },

    #[error("DuckLake stats for type {0} are not comparable yet")]
    UnsupportedType(String),
}

fn parse_bool(raw: &str) -> Result<bool, StatsParseError> {
    match raw.to_ascii_lowercase().as_str() {
        "1" | "true" => Ok(true),
        "0" | "false" => Ok(false),
        _ => Err(StatsParseError::InvalidValue {
            ty: "boolean".into(),
            raw: raw.into(),
        }),
    }
}

fn parse_float(raw: &str) -> Result<f64, StatsParseError> {
    match raw.to_ascii_lowercase().as_str() {
        "inf" | "+inf" | "infinity" | "+infinity" => Ok(f64::INFINITY),
        "-inf" | "-infinity" => Ok(f64::NEG_INFINITY),
        "nan" => Err(StatsParseError::InvalidValue {
            ty: "float".into(),
            raw: raw.into(),
        }),
        _ => raw
            .parse::<f64>()
            .map_err(|_| StatsParseError::InvalidValue {
                ty: "float".into(),
                raw: raw.into(),
            }),
    }
}

fn parse_decimal(raw: &str, scale: u8) -> Result<i128, StatsParseError> {
    let value = raw.trim();
    let negative = value.starts_with('-');
    let value = value
        .strip_prefix('-')
        .or_else(|| value.strip_prefix('+'))
        .unwrap_or(value);
    let mut parts = value.split('.');
    let whole = parts.next().unwrap_or("");
    let fraction = parts.next().unwrap_or("");
    if parts.next().is_some()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || fraction.len() > scale as usize
    {
        return Err(StatsParseError::InvalidValue {
            ty: "decimal".into(),
            raw: raw.into(),
        });
    }

    let scale_factor = 10_i128.pow(scale.into());
    let whole = if whole.is_empty() {
        0
    } else {
        whole
            .parse::<i128>()
            .map_err(|_| StatsParseError::InvalidValue {
                ty: "decimal".into(),
                raw: raw.into(),
            })?
    };
    let padded_fraction = format!("{fraction:0<width$}", width = scale as usize);
    let fraction = if padded_fraction.is_empty() {
        0
    } else {
        padded_fraction
            .parse::<i128>()
            .map_err(|_| StatsParseError::InvalidValue {
                ty: "decimal".into(),
                raw: raw.into(),
            })?
    };
    let unscaled = whole
        .checked_mul(scale_factor)
        .and_then(|value| value.checked_add(fraction))
        .ok_or_else(|| StatsParseError::InvalidValue {
            ty: "decimal".into(),
            raw: raw.into(),
        })?;
    Ok(if negative { -unscaled } else { unscaled })
}

fn parse_decimal_big(raw: &str, scale: u8) -> Result<(bool, String), StatsParseError> {
    let value = raw.trim();
    let negative = value.starts_with('-');
    let value = value
        .strip_prefix('-')
        .or_else(|| value.strip_prefix('+'))
        .unwrap_or(value);
    let mut parts = value.split('.');
    let whole = parts.next().unwrap_or("");
    let fraction = parts.next().unwrap_or("");
    if parts.next().is_some()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || fraction.len() > scale as usize
    {
        return Err(StatsParseError::InvalidValue {
            ty: "decimal".into(),
            raw: raw.into(),
        });
    }
    let padded_fraction = format!("{fraction:0<width$}", width = scale as usize);
    Ok(normalize_decimal_big(
        negative,
        format!("{whole}{padded_fraction}"),
    ))
}

fn parse_decimal_unscaled_big(raw: &str, scale: u8) -> Result<(bool, String), StatsParseError> {
    let value = raw.trim();
    let negative = value.starts_with('-');
    let digits = value
        .strip_prefix('-')
        .or_else(|| value.strip_prefix('+'))
        .unwrap_or(value);
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(StatsParseError::InvalidValue {
            ty: "decimal".into(),
            raw: raw.into(),
        });
    }
    let _ = scale;
    Ok(normalize_decimal_big(negative, digits.to_string()))
}

fn normalize_decimal_big(negative: bool, digits: String) -> (bool, String) {
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        (false, "0".to_string())
    } else {
        (negative, digits.to_string())
    }
}

fn align_decimal_scales(a: i128, a_scale: u8, b: i128, b_scale: u8) -> Option<(i128, i128)> {
    match a_scale.cmp(&b_scale) {
        Ordering::Equal => Some((a, b)),
        Ordering::Greater => {
            let factor = 10_i128.checked_pow((a_scale - b_scale).into())?;
            Some((a, b.checked_mul(factor)?))
        }
        Ordering::Less => {
            let factor = 10_i128.checked_pow((b_scale - a_scale).into())?;
            Some((a.checked_mul(factor)?, b))
        }
    }
}

fn compare_decimal_big(
    a_negative: bool,
    a_digits: &str,
    a_scale: u8,
    b_negative: bool,
    b_digits: &str,
    b_scale: u8,
) -> Ordering {
    if a_digits == "0" && b_digits == "0" {
        return Ordering::Equal;
    }
    match (a_negative, b_negative) {
        (true, false) => return Ordering::Less,
        (false, true) => return Ordering::Greater,
        _ => {}
    }

    let scale = a_scale.max(b_scale);
    let a = decimal_digits_at_scale(a_digits, a_scale, scale);
    let b = decimal_digits_at_scale(b_digits, b_scale, scale);
    let abs_order = a.len().cmp(&b.len()).then_with(|| a.cmp(&b));
    if a_negative {
        abs_order.reverse()
    } else {
        abs_order
    }
}

fn decimal_digits_at_scale(digits: &str, source_scale: u8, target_scale: u8) -> String {
    let mut digits = digits.to_string();
    digits.extend(std::iter::repeat_n(
        '0',
        usize::from(target_scale - source_scale),
    ));
    digits
}

fn parse_date_days(raw: &str) -> Result<i64, StatsParseError> {
    match raw.to_ascii_lowercase().as_str() {
        "infinity" | "+infinity" => return Ok(DATE_POS_INFINITY_DAYS),
        "-infinity" => return Ok(DATE_NEG_INFINITY_DAYS),
        _ => {}
    }
    let (days, end) = parse_civil_date_prefix(raw, "date")?;
    if end != raw.len() {
        return Err(StatsParseError::InvalidValue {
            ty: "date".into(),
            raw: raw.into(),
        });
    }
    Ok(days)
}

/// Parses a leading `YYYY-MM-DD` (years may exceed four digits) with an
/// optional ` (BC)` suffix, as rendered by DuckDB. Returns the day count from
/// the Unix epoch and the byte offset just past the consumed prefix.
fn parse_civil_date_prefix(value: &str, ty: &str) -> Result<(i64, usize), StatsParseError> {
    let invalid = || StatsParseError::InvalidValue {
        ty: ty.into(),
        raw: value.into(),
    };
    let bytes = value.as_bytes();
    let year_len = bytes
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    if year_len < 4 || bytes.get(year_len) != Some(&b'-') {
        return Err(invalid());
    }
    let year = parse_i64_slice(value, 0, year_len, ty)?;
    let month_start = year_len + 1;
    if bytes.get(month_start + 2) != Some(&b'-') {
        return Err(invalid());
    }
    let month = parse_i64_slice(value, month_start, month_start + 2, ty)?;
    let day_start = month_start + 3;
    let month_and_day_are_digits = bytes[month_start..month_start + 2]
        .iter()
        .chain(bytes.get(day_start..day_start + 2).unwrap_or_default())
        .all(u8::is_ascii_digit);
    if value.len() < day_start + 2 || !month_and_day_are_digits {
        return Err(invalid());
    }
    let day = parse_i64_slice(value, day_start, day_start + 2, ty)?;
    let mut end = day_start + 2;
    let mut year = year;
    if value[end..].starts_with(" (BC)") {
        // DuckDB's year 1 BC is astronomical year 0.
        year = 1 - year;
        end += " (BC)".len();
    }
    Ok((days_from_civil(year, month, day), end))
}

fn parse_time_nanos(raw: &str) -> Result<i128, StatsParseError> {
    let value = raw.trim();
    if value.len() < 8 {
        return Err(StatsParseError::InvalidValue {
            ty: "time".into(),
            raw: raw.into(),
        });
    }
    let hour = parse_i128_slice(value, 0, 2, "time")?;
    let minute = parse_i128_slice(value, 3, 5, "time")?;
    let second = parse_i128_slice(value, 6, 8, "time")?;
    let rest = value.get(8..).unwrap_or("");
    let fraction_nanos = parse_fraction_nanos(rest);
    Ok((hour * 3_600 + minute * 60 + second) * 1_000_000_000 + fraction_nanos)
}

fn parse_timestamp_nanos(raw: &str) -> Result<i128, StatsParseError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "infinity" | "+infinity" => return Ok(TIMESTAMP_POS_INFINITY_NANOS),
        "-infinity" => return Ok(TIMESTAMP_NEG_INFINITY_NANOS),
        _ => {}
    }
    let value = raw.trim().replace('T', " ");
    let (days, date_end) = parse_civil_date_prefix(&value, "timestamp")?;
    let time = value
        .get(date_end..)
        .and_then(|rest| rest.strip_prefix(' '))
        .filter(|time| time.len() >= 8)
        .ok_or_else(|| StatsParseError::InvalidValue {
            ty: "timestamp".into(),
            raw: raw.into(),
        })?;
    let hour = parse_i128_slice(time, 0, 2, "timestamp")?;
    let minute = parse_i128_slice(time, 3, 5, "timestamp")?;
    let second = parse_i128_slice(time, 6, 8, "timestamp")?;
    let rest = time.get(8..).unwrap_or("").trim();
    let fraction_nanos = parse_fraction_nanos(rest);
    let offset_seconds = parse_timezone_offset_seconds(rest).unwrap_or(0);
    let local_seconds = days as i128 * 86_400 + hour * 3_600 + minute * 60 + second;
    Ok((local_seconds - offset_seconds as i128) * 1_000_000_000 + fraction_nanos)
}

fn parse_interval(raw: &str) -> Result<(i32, i32, i64), StatsParseError> {
    let mut months = 0_i64;
    let mut days = 0_i64;
    let mut nanos = 0_i128;
    let tokens = raw.split_whitespace().collect::<Vec<_>>();
    let mut idx = 0;

    if tokens.is_empty() {
        return Err(invalid_interval(raw));
    }

    while idx < tokens.len() {
        let token = tokens[idx].trim_matches(',');
        if token.contains(':') {
            nanos = checked_interval_i128_add(nanos, parse_interval_clock_nanos(token, raw)?, raw)?;
            idx += 1;
            continue;
        }

        let amount = token.parse::<i64>().map_err(|_| invalid_interval(raw))?;
        let Some(unit) = tokens.get(idx + 1) else {
            return Err(invalid_interval(raw));
        };
        match unit.trim_matches(',').to_ascii_lowercase().as_str() {
            "year" | "years" | "yr" | "yrs" => {
                months = checked_interval_i64_add(
                    months,
                    amount
                        .checked_mul(12)
                        .ok_or_else(|| invalid_interval(raw))?,
                    raw,
                )?;
            }
            "month" | "months" | "mon" | "mons" => {
                months = checked_interval_i64_add(months, amount, raw)?;
            }
            "week" | "weeks" => {
                days = checked_interval_i64_add(
                    days,
                    amount.checked_mul(7).ok_or_else(|| invalid_interval(raw))?,
                    raw,
                )?;
            }
            "day" | "days" => {
                days = checked_interval_i64_add(days, amount, raw)?;
            }
            "hour" | "hours" | "hr" | "hrs" => {
                nanos = checked_interval_i128_add(
                    nanos,
                    interval_unit_nanos(amount, 3_600_000_000_000, raw)?,
                    raw,
                )?;
            }
            "minute" | "minutes" | "min" | "mins" => {
                nanos = checked_interval_i128_add(
                    nanos,
                    interval_unit_nanos(amount, 60_000_000_000, raw)?,
                    raw,
                )?;
            }
            "second" | "seconds" | "sec" | "secs" => {
                nanos = checked_interval_i128_add(
                    nanos,
                    interval_unit_nanos(amount, 1_000_000_000, raw)?,
                    raw,
                )?;
            }
            "millisecond" | "milliseconds" | "msec" | "msecs" | "ms" => {
                nanos = checked_interval_i128_add(
                    nanos,
                    interval_unit_nanos(amount, 1_000_000, raw)?,
                    raw,
                )?;
            }
            "microsecond" | "microseconds" | "usec" | "usecs" | "us" => {
                nanos = checked_interval_i128_add(
                    nanos,
                    interval_unit_nanos(amount, 1_000, raw)?,
                    raw,
                )?;
            }
            "nanosecond" | "nanoseconds" | "nsec" | "nsecs" | "ns" => {
                nanos = checked_interval_i128_add(nanos, i128::from(amount), raw)?;
            }
            _ => return Err(invalid_interval(raw)),
        }
        idx += 2;
    }

    let months = i32::try_from(months).map_err(|_| invalid_interval(raw))?;
    let days = i32::try_from(days).map_err(|_| invalid_interval(raw))?;
    let nanoseconds = i64::try_from(nanos).map_err(|_| invalid_interval(raw))?;
    Ok((months, days, nanoseconds))
}

fn parse_interval_clock_nanos(raw_token: &str, raw: &str) -> Result<i128, StatsParseError> {
    let negative = raw_token.starts_with('-');
    let token = raw_token
        .strip_prefix('-')
        .or_else(|| raw_token.strip_prefix('+'))
        .unwrap_or(raw_token);
    let parts = token.split(':').collect::<Vec<_>>();
    if parts.len() != 3 {
        return Err(invalid_interval(raw));
    }

    let hours = parts[0]
        .parse::<i128>()
        .map_err(|_| invalid_interval(raw))?;
    let minutes = parts[1]
        .parse::<i128>()
        .map_err(|_| invalid_interval(raw))?;
    let (seconds, nanos) = parse_interval_seconds_nanos(parts[2], raw)?;
    let total = hours
        .checked_mul(3_600_000_000_000)
        .and_then(|value| value.checked_add(minutes.checked_mul(60_000_000_000)?))
        .and_then(|value| value.checked_add(seconds.checked_mul(1_000_000_000)?))
        .and_then(|value| value.checked_add(nanos))
        .ok_or_else(|| invalid_interval(raw))?;
    Ok(if negative { -total } else { total })
}

fn parse_interval_seconds_nanos(
    raw_seconds: &str,
    raw: &str,
) -> Result<(i128, i128), StatsParseError> {
    let mut parts = raw_seconds.split('.');
    let seconds = parts
        .next()
        .unwrap_or("")
        .parse::<i128>()
        .map_err(|_| invalid_interval(raw))?;
    let fraction = parts.next().unwrap_or("");
    if parts.next().is_some() || fraction.len() > 9 || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(invalid_interval(raw));
    }
    let nanos = if fraction.is_empty() {
        0
    } else {
        format!("{fraction:0<9}")
            .parse::<i128>()
            .map_err(|_| invalid_interval(raw))?
    };
    Ok((seconds, nanos))
}

fn checked_interval_i64_add(lhs: i64, rhs: i64, raw: &str) -> Result<i64, StatsParseError> {
    lhs.checked_add(rhs).ok_or_else(|| invalid_interval(raw))
}

fn checked_interval_i128_add(lhs: i128, rhs: i128, raw: &str) -> Result<i128, StatsParseError> {
    lhs.checked_add(rhs).ok_or_else(|| invalid_interval(raw))
}

fn interval_unit_nanos(amount: i64, unit_nanos: i128, raw: &str) -> Result<i128, StatsParseError> {
    i128::from(amount)
        .checked_mul(unit_nanos)
        .ok_or_else(|| invalid_interval(raw))
}

fn invalid_interval(raw: &str) -> StatsParseError {
    StatsParseError::InvalidValue {
        ty: "interval".into(),
        raw: raw.into(),
    }
}

fn compare_intervals(
    a_months: i32,
    a_days: i32,
    a_nanoseconds: i64,
    b_months: i32,
    b_days: i32,
    b_nanoseconds: i64,
) -> Option<Ordering> {
    if (a_months, a_days, a_nanoseconds) == (b_months, b_days, b_nanoseconds) {
        return Some(Ordering::Equal);
    }

    if a_days == 0 && a_nanoseconds == 0 && b_days == 0 && b_nanoseconds == 0 {
        return Some(a_months.cmp(&b_months));
    }

    if a_months == b_months && a_nanoseconds == 0 && b_nanoseconds == 0 {
        return Some(a_days.cmp(&b_days));
    }

    if a_months == b_months && a_days == b_days {
        return Some(a_nanoseconds.cmp(&b_nanoseconds));
    }

    None
}

fn parse_fraction_nanos(raw: &str) -> i128 {
    let Some(fraction) = raw.trim().strip_prefix('.') else {
        return 0;
    };
    let end = fraction
        .find(|ch: char| !ch.is_ascii_digit())
        .unwrap_or(fraction.len());
    let digits = &fraction[..end.min(9)];
    let padded = format!("{digits:0<9}");
    padded.parse::<i128>().unwrap_or(0)
}

fn parse_timezone_offset_seconds(raw: &str) -> Option<i64> {
    let value = raw.trim();
    let value = if let Some(fraction) = value.strip_prefix('.') {
        let end = fraction
            .find(|ch: char| !ch.is_ascii_digit())
            .unwrap_or(fraction.len());
        fraction[end..].trim()
    } else {
        value
    };
    if value.is_empty() || value.eq_ignore_ascii_case("z") {
        return Some(0);
    }

    let sign = match value.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let body = &value[1..];
    let hour = body.get(0..2)?.parse::<i64>().ok()?;
    let minute = if body.len() >= 5 && body.as_bytes().get(2) == Some(&b':') {
        body.get(3..5)?.parse::<i64>().ok()?
    } else if body.len() >= 4 {
        body.get(2..4)?.parse::<i64>().ok()?
    } else {
        0
    };
    Some(sign * (hour * 3_600 + minute * 60))
}

fn parse_hex_bytes(raw: &str) -> Result<Vec<u8>, StatsParseError> {
    let value = raw
        .strip_prefix("\\x")
        .or_else(|| raw.strip_prefix("0x"))
        .unwrap_or(raw);
    if !value.len().is_multiple_of(2) {
        return Err(StatsParseError::InvalidValue {
            ty: "blob".into(),
            raw: raw.into(),
        });
    }
    let mut out = Vec::with_capacity(value.len() / 2);
    for offset in (0..value.len()).step_by(2) {
        let byte = u8::from_str_radix(&value[offset..offset + 2], 16).map_err(|_| {
            StatsParseError::InvalidValue {
                ty: "blob".into(),
                raw: raw.into(),
            }
        })?;
        out.push(byte);
    }
    Ok(out)
}

fn parse_uuid(raw: &str) -> Result<[u8; 16], StatsParseError> {
    let hex: String = raw.chars().filter(|ch| *ch != '-').collect();
    let bytes = parse_hex_bytes(&hex)?;
    let bytes: [u8; 16] = bytes
        .try_into()
        .map_err(|_| StatsParseError::InvalidValue {
            ty: "uuid".into(),
            raw: raw.into(),
        })?;
    Ok(bytes)
}

fn parse_i64_slice(raw: &str, start: usize, end: usize, ty: &str) -> Result<i64, StatsParseError> {
    raw.get(start..end)
        .ok_or_else(|| StatsParseError::InvalidValue {
            ty: ty.into(),
            raw: raw.into(),
        })?
        .parse::<i64>()
        .map_err(|_| StatsParseError::InvalidValue {
            ty: ty.into(),
            raw: raw.into(),
        })
}

fn parse_i128_slice(
    raw: &str,
    start: usize,
    end: usize,
    ty: &str,
) -> Result<i128, StatsParseError> {
    raw.get(start..end)
        .ok_or_else(|| StatsParseError::InvalidValue {
            ty: ty.into(),
            raw: raw.into(),
        })?
        .parse::<i128>()
        .map_err(|_| StatsParseError::InvalidValue {
            ty: ty.into(),
            raw: raw.into(),
        })
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month_prime = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * month_prime + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

#[cfg(test)]
#[path = "stats/tests.rs"]
mod tests;
