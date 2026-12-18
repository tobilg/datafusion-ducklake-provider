use std::fmt;
use std::str::FromStr;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DuckLakeType {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Int128,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    UInt128,
    Float32,
    Float64,
    Decimal {
        width: u8,
        scale: u8,
    },
    Time,
    TimeNs,
    Date,
    Timestamp,
    TimestampUs,
    TimestampMs,
    TimestampNs,
    TimestampS,
    TimestampTz,
    /// `TIMESTAMP WITH TIME ZONE` in nanoseconds. Needs DuckLake 1.1.
    TimestampTzNs,
    TimeTz,
    Interval,
    Varchar,
    Blob,
    Uuid,
    Struct,
    Map,
    List,
    Json,
    Variant,
    Geometry,
    /// A column that holds only NULLs. Needs DuckLake 1.1.
    Null,
    Unknown,
}

impl DuckLakeType {
    pub fn parse(raw: &str) -> Result<Self, TypeParseError> {
        raw.parse()
    }

    pub fn canonical_name(&self) -> String {
        self.to_string()
    }

    pub fn is_valid_promotion_from(&self, from: &DuckLakeType) -> bool {
        integer_can_promote(from, self)
            || matches!(
                (from, self),
                (DuckLakeType::Float32, DuckLakeType::Float64)
                    | (DuckLakeType::Varchar, DuckLakeType::Json)
                    | (
                        DuckLakeType::Timestamp | DuckLakeType::TimestampUs,
                        DuckLakeType::TimestampTz
                    )
            )
            || decimal_can_promote(from, self)
    }

    pub fn is_valid_file_read_cast_from(&self, from: &DuckLakeType) -> bool {
        self.is_valid_promotion_from(from)
            || timestamp_file_read_cast(from, self)
            || geometry_file_read_cast(from, self)
            || variant_file_read_cast(from, self)
    }

    pub fn is_signed_integer(&self) -> bool {
        matches!(
            self,
            DuckLakeType::Int8
                | DuckLakeType::Int16
                | DuckLakeType::Int32
                | DuckLakeType::Int64
                | DuckLakeType::Int128
        )
    }

    pub fn is_unsigned_integer(&self) -> bool {
        matches!(
            self,
            DuckLakeType::UInt8
                | DuckLakeType::UInt16
                | DuckLakeType::UInt32
                | DuckLakeType::UInt64
                | DuckLakeType::UInt128
        )
    }

    pub fn is_float(&self) -> bool {
        matches!(self, DuckLakeType::Float32 | DuckLakeType::Float64)
    }

    pub fn is_temporal(&self) -> bool {
        matches!(
            self,
            DuckLakeType::Date
                | DuckLakeType::Time
                | DuckLakeType::TimeNs
                | DuckLakeType::TimeTz
                | DuckLakeType::Timestamp
                | DuckLakeType::TimestampUs
                | DuckLakeType::TimestampMs
                | DuckLakeType::TimestampNs
                | DuckLakeType::TimestampTzNs
                | DuckLakeType::TimestampS
                | DuckLakeType::TimestampTz
        )
    }
}

fn integer_can_promote(from: &DuckLakeType, to: &DuckLakeType) -> bool {
    let Some((from_signed, from_bits)) = integer_kind(from) else {
        return false;
    };
    let Some((to_signed, to_bits)) = integer_kind(to) else {
        return false;
    };

    match (from_signed, to_signed) {
        (true, true) | (false, false) => to_bits > from_bits,
        (false, true) => to_bits > from_bits,
        (true, false) => false,
    }
}

fn integer_kind(ty: &DuckLakeType) -> Option<(bool, u16)> {
    match ty {
        DuckLakeType::Int8 => Some((true, 8)),
        DuckLakeType::Int16 => Some((true, 16)),
        DuckLakeType::Int32 => Some((true, 32)),
        DuckLakeType::Int64 => Some((true, 64)),
        DuckLakeType::Int128 => Some((true, 128)),
        DuckLakeType::UInt8 => Some((false, 8)),
        DuckLakeType::UInt16 => Some((false, 16)),
        DuckLakeType::UInt32 => Some((false, 32)),
        DuckLakeType::UInt64 => Some((false, 64)),
        DuckLakeType::UInt128 => Some((false, 128)),
        _ => None,
    }
}

fn decimal_can_promote(from: &DuckLakeType, to: &DuckLakeType) -> bool {
    let (
        DuckLakeType::Decimal {
            width: from_width,
            scale: from_scale,
        },
        DuckLakeType::Decimal {
            width: to_width,
            scale: to_scale,
        },
    ) = (from, to)
    else {
        return false;
    };

    let from_integer_digits = from_width.saturating_sub(*from_scale);
    let to_integer_digits = to_width.saturating_sub(*to_scale);
    to_scale >= from_scale && to_integer_digits >= from_integer_digits
}

fn timestamp_file_read_cast(from: &DuckLakeType, to: &DuckLakeType) -> bool {
    // A file column with a time zone reads as either zoned type: the file
    // records its own unit, and the two types differ only in that.
    if matches!(
        (from, to),
        (DuckLakeType::TimestampTz, DuckLakeType::TimestampTzNs)
            | (DuckLakeType::TimestampTzNs, DuckLakeType::TimestampTz)
    ) {
        return true;
    }
    let from_precision = timestamp_precision(from);
    let to_precision = timestamp_precision(to);

    matches!(
        (from_precision, to_precision),
        (
            Some(TimestampPrecision::Nanosecond),
            Some(TimestampPrecision::Nanosecond | TimestampPrecision::Microsecond),
        ) | (
            Some(
                TimestampPrecision::Second
                    | TimestampPrecision::Millisecond
                    | TimestampPrecision::Microsecond,
            ),
            Some(_),
        )
    )
}

fn geometry_file_read_cast(from: &DuckLakeType, to: &DuckLakeType) -> bool {
    matches!((from, to), (DuckLakeType::Blob, DuckLakeType::Geometry))
}

fn variant_file_read_cast(from: &DuckLakeType, to: &DuckLakeType) -> bool {
    matches!((from, to), (DuckLakeType::Blob, DuckLakeType::Variant))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimestampPrecision {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

fn timestamp_precision(ty: &DuckLakeType) -> Option<TimestampPrecision> {
    match ty {
        DuckLakeType::TimestampS => Some(TimestampPrecision::Second),
        DuckLakeType::TimestampMs => Some(TimestampPrecision::Millisecond),
        DuckLakeType::Timestamp | DuckLakeType::TimestampUs => {
            Some(TimestampPrecision::Microsecond)
        }
        DuckLakeType::TimestampNs => Some(TimestampPrecision::Nanosecond),
        DuckLakeType::TimestampTz => None,
        _ => None,
    }
}

impl FromStr for DuckLakeType {
    type Err = TypeParseError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let value = raw.trim();
        let lower = value.to_ascii_lowercase();
        if lower.starts_with("decimal(") && lower.ends_with(')') {
            let inner = &lower[8..lower.len() - 1];
            let mut parts = inner.split(',');
            let width = parts
                .next()
                .ok_or_else(|| TypeParseError::InvalidDecimal(value.to_string()))?
                .trim()
                .parse::<u8>()
                .map_err(|_| TypeParseError::InvalidDecimal(value.to_string()))?;
            let scale = parts
                .next()
                .ok_or_else(|| TypeParseError::InvalidDecimal(value.to_string()))?
                .trim()
                .parse::<u8>()
                .map_err(|_| TypeParseError::InvalidDecimal(value.to_string()))?;
            // The DuckLake spec caps decimal precision at 38; widths up to 76 are
            // accepted leniently because the Arrow Decimal256 mapping can represent
            // them and other writers may produce them.
            if parts.next().is_some() || width == 0 || width > 76 || scale > width {
                return Err(TypeParseError::InvalidDecimal(value.to_string()));
            }
            return Ok(DuckLakeType::Decimal { width, scale });
        }

        match lower.as_str() {
            "boolean" => Ok(DuckLakeType::Boolean),
            "int8" => Ok(DuckLakeType::Int8),
            "int16" => Ok(DuckLakeType::Int16),
            "int32" => Ok(DuckLakeType::Int32),
            "int64" => Ok(DuckLakeType::Int64),
            "int128" => Ok(DuckLakeType::Int128),
            "uint8" => Ok(DuckLakeType::UInt8),
            "uint16" => Ok(DuckLakeType::UInt16),
            "uint32" => Ok(DuckLakeType::UInt32),
            "uint64" => Ok(DuckLakeType::UInt64),
            "uint128" => Ok(DuckLakeType::UInt128),
            "float32" => Ok(DuckLakeType::Float32),
            "float64" => Ok(DuckLakeType::Float64),
            "time" => Ok(DuckLakeType::Time),
            "time_ns" => Ok(DuckLakeType::TimeNs),
            "date" => Ok(DuckLakeType::Date),
            "timestamp" => Ok(DuckLakeType::Timestamp),
            "timestamp_us" => Ok(DuckLakeType::TimestampUs),
            "timestamp_ms" => Ok(DuckLakeType::TimestampMs),
            "timestamp_ns" => Ok(DuckLakeType::TimestampNs),
            "timestamp_s" => Ok(DuckLakeType::TimestampS),
            "timestamptz" => Ok(DuckLakeType::TimestampTz),
            "timestamptz_ns" => Ok(DuckLakeType::TimestampTzNs),
            "null" => Ok(DuckLakeType::Null),
            "timetz" => Ok(DuckLakeType::TimeTz),
            "interval" => Ok(DuckLakeType::Interval),
            "varchar" => Ok(DuckLakeType::Varchar),
            "blob" => Ok(DuckLakeType::Blob),
            "uuid" => Ok(DuckLakeType::Uuid),
            "struct" => Ok(DuckLakeType::Struct),
            "map" => Ok(DuckLakeType::Map),
            "list" => Ok(DuckLakeType::List),
            "json" => Ok(DuckLakeType::Json),
            "variant" => Ok(DuckLakeType::Variant),
            "geometry" => Ok(DuckLakeType::Geometry),
            "unknown" => Ok(DuckLakeType::Unknown),
            _ => Err(TypeParseError::Unsupported(value.to_string())),
        }
    }
}

impl fmt::Display for DuckLakeType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DuckLakeType::Boolean => f.write_str("boolean"),
            DuckLakeType::Int8 => f.write_str("int8"),
            DuckLakeType::Int16 => f.write_str("int16"),
            DuckLakeType::Int32 => f.write_str("int32"),
            DuckLakeType::Int64 => f.write_str("int64"),
            DuckLakeType::Int128 => f.write_str("int128"),
            DuckLakeType::UInt8 => f.write_str("uint8"),
            DuckLakeType::UInt16 => f.write_str("uint16"),
            DuckLakeType::UInt32 => f.write_str("uint32"),
            DuckLakeType::UInt64 => f.write_str("uint64"),
            DuckLakeType::UInt128 => f.write_str("uint128"),
            DuckLakeType::Float32 => f.write_str("float32"),
            DuckLakeType::Float64 => f.write_str("float64"),
            DuckLakeType::Decimal { width, scale } => write!(f, "decimal({width},{scale})"),
            DuckLakeType::Time => f.write_str("time"),
            DuckLakeType::TimeNs => f.write_str("time_ns"),
            DuckLakeType::Date => f.write_str("date"),
            DuckLakeType::Timestamp => f.write_str("timestamp"),
            DuckLakeType::TimestampUs => f.write_str("timestamp_us"),
            DuckLakeType::TimestampMs => f.write_str("timestamp_ms"),
            DuckLakeType::TimestampNs => f.write_str("timestamp_ns"),
            DuckLakeType::TimestampS => f.write_str("timestamp_s"),
            DuckLakeType::TimestampTz => f.write_str("timestamptz"),
            DuckLakeType::TimestampTzNs => f.write_str("timestamptz_ns"),
            DuckLakeType::Null => f.write_str("null"),
            DuckLakeType::TimeTz => f.write_str("timetz"),
            DuckLakeType::Interval => f.write_str("interval"),
            DuckLakeType::Varchar => f.write_str("varchar"),
            DuckLakeType::Blob => f.write_str("blob"),
            DuckLakeType::Uuid => f.write_str("uuid"),
            DuckLakeType::Struct => f.write_str("struct"),
            DuckLakeType::Map => f.write_str("map"),
            DuckLakeType::List => f.write_str("list"),
            DuckLakeType::Json => f.write_str("json"),
            DuckLakeType::Variant => f.write_str("variant"),
            DuckLakeType::Geometry => f.write_str("geometry"),
            DuckLakeType::Unknown => f.write_str("unknown"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TypeParseError {
    #[error("unsupported DuckLake type {0}")]
    Unsupported(String),

    #[error("invalid DuckLake decimal type {0}")]
    InvalidDecimal(String),
}

pub fn is_valid_promotion(from: &str, to: &str) -> bool {
    let Ok(from) = DuckLakeType::parse(from) else {
        return false;
    };
    let Ok(to) = DuckLakeType::parse(to) else {
        return false;
    };
    to.is_valid_promotion_from(&from)
}

pub fn is_valid_file_read_cast(from: &str, to: &str) -> bool {
    let Ok(from) = DuckLakeType::parse(from) else {
        return false;
    };
    let Ok(to) = DuckLakeType::parse(to) else {
        return false;
    };
    to.is_valid_file_read_cast_from(&from)
}

#[cfg(test)]
#[path = "types/tests.rs"]
mod tests;
