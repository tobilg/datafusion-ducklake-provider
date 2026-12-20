//! Conversions between the forms a DuckLake `variant` value takes and the
//! Arrow layout the provider exposes.
//!
//! The provider exposes a variant column as the unshredded Parquet Variant
//! layout: a nullable struct of `metadata` and `value`, both `BinaryView`,
//! tagged with the `arrow.parquet.variant` extension type. This is the
//! layout `datafusion-variant` builds, so its functions accept the columns.
//!
//! A variant reaches the provider in three forms:
//!
//! - From a Parquet data file, as a variant struct that may be shredded
//!   (with a `typed_value` child). It is unshredded on read.
//! - From inlined data in a catalog without a native variant type (SQLite,
//!   Postgres) or read through an encoding expression (DuckDB, Quack), as one
//!   binary value: the variant metadata followed by the variant value.
//! - From a query, in any of the layouts `datafusion-variant` produces.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, BinaryViewBuilder, BooleanArray,
    LargeBinaryArray, ListArray, StructArray, UInt64Array, new_null_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{cast, nullif, take};
use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
use datafusion::error::{DataFusionError, Result};
use parquet::variant::{Variant, VariantArray, VariantBuilder, shred_variant, unshred_variant};

/// Field metadata key of an Arrow extension type name.
const EXTENSION_NAME_KEY: &str = "ARROW:extension:name";
/// Arrow extension type name of a Parquet Variant column.
pub(crate) const VARIANT_EXTENSION_NAME: &str = "arrow.parquet.variant";

/// The children of the unshredded variant struct.
pub(crate) fn variant_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new("metadata", DataType::BinaryView, false),
        Field::new("value", DataType::BinaryView, false),
    ])
}

/// The Arrow type of a variant column.
pub(crate) fn variant_data_type() -> DataType {
    DataType::Struct(variant_struct_fields())
}

/// Adds the variant extension type to a field of [`variant_data_type`].
pub(crate) fn with_variant_extension(field: Field) -> Field {
    let mut metadata = field.metadata().clone();
    metadata.insert(
        EXTENSION_NAME_KEY.to_string(),
        VARIANT_EXTENSION_NAME.to_string(),
    );
    metadata.insert("ARROW:extension:metadata".to_string(), String::new());
    field.with_metadata(metadata)
}

/// An all-NULL variant array.
pub(crate) fn null_variant_array(len: usize) -> ArrayRef {
    new_null_array(&variant_data_type(), len)
}

/// `len` copies of a string variant. DuckDB reads the default of a variant
/// column, which DuckLake stores as text, as such a string.
pub(crate) fn string_variant_array(text: &str, len: usize) -> Result<ArrayRef> {
    let mut builder = VariantBuilder::new();
    builder.append_value(text);
    let (metadata_bytes, value_bytes) = builder.finish();
    let mut metadata = BinaryViewBuilder::with_capacity(len);
    let mut value = BinaryViewBuilder::with_capacity(len);
    for _ in 0..len {
        metadata.append_value(&metadata_bytes);
        value.append_value(&value_bytes);
    }
    build_variant_struct(Arc::new(metadata.finish()), Arc::new(value.finish()), None)
}

/// Converts a variant in any supported form to the unshredded layout of
/// [`variant_data_type`].
pub(crate) fn canonical_variant_array(array: &ArrayRef) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Null => Ok(null_variant_array(array.len())),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            encoded_variant_array(array)
        }
        DataType::Struct(_) => struct_variant_array(array),
        other => Err(DataFusionError::Plan(format!(
            "DuckLake variant column has unsupported Arrow type {other}"
        ))),
    }
}

/// Unshreds a variant struct and normalizes its children to `BinaryView`.
fn struct_variant_array(array: &ArrayRef) -> Result<ArrayRef> {
    if array.data_type() == &variant_data_type() {
        return Ok(Arc::clone(array));
    }
    let variant = VariantArray::try_new(array.as_ref()).map_err(variant_error)?;
    let variant = if variant.typed_value_column().is_some() {
        unshred_variant(&variant).map_err(variant_error)?
    } else {
        variant
    };
    let nulls = variant.nulls().cloned();
    let metadata = binary_view(variant.metadata_column())?;
    let value = binary_view(variant.value_column())?;
    build_variant_struct(metadata, value, nulls)
}

fn binary_view(array: &ArrayRef) -> Result<ArrayRef> {
    if array.data_type() == &DataType::BinaryView {
        return Ok(Arc::clone(array));
    }
    cast(array, &DataType::BinaryView).map_err(DataFusionError::from)
}

/// Builds the variant struct. Rows that are NULL in the struct get empty
/// children, so the non-nullable child fields hold no NULLs.
fn build_variant_struct(
    metadata: ArrayRef,
    value: ArrayRef,
    nulls: Option<NullBuffer>,
) -> Result<ArrayRef> {
    let len = metadata.len();
    let needs_fill = metadata.null_count() > 0 || value.null_count() > 0;
    let (metadata, value) = if needs_fill {
        (
            fill_null_binary(&metadata, nulls.as_ref())?,
            fill_null_binary(&value, nulls.as_ref())?,
        )
    } else {
        (metadata, value)
    };
    debug_assert_eq!(value.len(), len);
    let array = StructArray::try_new(variant_struct_fields(), vec![metadata, value], nulls)?;
    Ok(Arc::new(array))
}

/// Replaces NULLs in a variant child with empty bytes. A NULL in a row the
/// struct keeps is a malformed variant.
fn fill_null_binary(array: &ArrayRef, struct_nulls: Option<&NullBuffer>) -> Result<ArrayRef> {
    let array = array.as_binary_view();
    let mut builder = BinaryViewBuilder::with_capacity(array.len());
    for row in 0..array.len() {
        if array.is_null(row) {
            if struct_nulls.is_none_or(|nulls| nulls.is_valid(row)) {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake variant row {row} has no metadata or value"
                )));
            }
            builder.append_value(b"");
        } else {
            builder.append_value(array.value(row));
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Splits values that hold the variant metadata followed by the variant
/// value, the form DuckLake inlines a variant in.
fn encoded_variant_array(array: &ArrayRef) -> Result<ArrayRef> {
    let array = binary_view(array)?;
    let array: &BinaryViewArray = array.as_binary_view();
    let mut metadata = BinaryViewBuilder::with_capacity(array.len());
    let mut value = BinaryViewBuilder::with_capacity(array.len());
    for row in 0..array.len() {
        if array.is_null(row) {
            metadata.append_value(b"");
            value.append_value(b"");
            continue;
        }
        let bytes = array.value(row);
        let split = variant_metadata_len(bytes)?;
        metadata.append_value(&bytes[..split]);
        value.append_value(&bytes[split..]);
    }
    build_variant_struct(
        Arc::new(metadata.finish()),
        Arc::new(value.finish()),
        array.nulls().cloned(),
    )
}

/// The length in bytes of the variant metadata at the start of `bytes`.
///
/// The metadata is a header byte, the dictionary size, `size + 1` offsets
/// and the dictionary strings; the last offset is the length of the strings.
pub(crate) fn variant_metadata_len(bytes: &[u8]) -> Result<usize> {
    let malformed =
        || DataFusionError::Plan("DuckLake inlined variant value is malformed".to_string());
    let header = *bytes.first().ok_or_else(malformed)?;
    if header & 0x0f != 1 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake inlined variant has unsupported metadata version {}",
            header & 0x0f
        )));
    }
    let offset_size = usize::from((header >> 6) + 1);
    let read = |position: usize| -> Result<usize> {
        let field = bytes
            .get(position..position + offset_size)
            .ok_or_else(malformed)?;
        Ok(field
            .iter()
            .rev()
            .fold(0usize, |acc, byte| (acc << 8) | usize::from(*byte)))
    };
    let dictionary_size = read(1)?;
    let offsets_start = 1 + offset_size;
    let last_offset = read(offsets_start + dictionary_size * offset_size)?;
    let len = offsets_start + (dictionary_size + 1) * offset_size + last_offset;
    if len > bytes.len() {
        return Err(malformed());
    }
    Ok(len)
}

/// How deep [`infer_shredding_type`] looks into nested objects and lists.
const MAX_SHREDDING_DEPTH: usize = 8;
/// How many fields of one object [`infer_shredding_type`] shreds.
const MAX_SHREDDED_FIELDS: usize = 128;

/// The type of a variant value, for picking a shredded type. Each integer
/// width and decimal layout is its own type: DuckDB shreds a value only to
/// its own type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShreddingKind {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Float,
    Double,
    /// `width` is the byte width of the unscaled value: 4, 8 or 16.
    Decimal {
        width: u8,
        scale: u8,
    },
    Date,
    Time,
    Timestamp {
        nanos: bool,
        utc: bool,
    },
    Binary,
    String,
    Uuid,
    Object,
    List,
}

impl ShreddingKind {
    /// The rank DuckDB breaks a tie between types seen equally often with:
    /// the lower rank wins. Decimals share one rank, and count together.
    fn rank(self) -> u8 {
        match self {
            Self::Boolean => 0,
            Self::Int8 => 1,
            Self::Int16 => 2,
            Self::Int32 => 3,
            Self::Int64 => 4,
            Self::Float => 5,
            Self::Double => 6,
            Self::Decimal { .. } => 7,
            Self::Date => 8,
            Self::Time => 9,
            Self::Timestamp {
                nanos: false,
                utc: false,
            } => 10,
            Self::Timestamp {
                nanos: true,
                utc: false,
            } => 11,
            Self::Timestamp {
                nanos: false,
                utc: true,
            } => 12,
            Self::Timestamp {
                nanos: true,
                utc: true,
            } => 13,
            Self::Binary => 14,
            Self::String => 15,
            Self::Uuid => 16,
            Self::Object => 17,
            Self::List => 18,
        }
    }
}

/// What the values at one path of a variant column look like.
#[derive(Debug, Default)]
struct ShreddingShape {
    kinds: Vec<(ShreddingKind, usize)>,
    fields: Vec<(String, ShreddingShape)>,
    element: Option<Box<ShreddingShape>>,
}

impl ShreddingShape {
    fn count(&mut self, kind: ShreddingKind) {
        match self.kinds.iter_mut().find(|(seen, _)| *seen == kind) {
            Some((_, count)) => *count += 1,
            None => self.kinds.push((kind, 1)),
        }
    }

    fn observe(&mut self, value: &Variant<'_, '_>, depth: usize) {
        let kind = match value {
            Variant::Null => return,
            Variant::BooleanTrue | Variant::BooleanFalse => ShreddingKind::Boolean,
            Variant::Int8(_) => ShreddingKind::Int8,
            Variant::Int16(_) => ShreddingKind::Int16,
            Variant::Int32(_) => ShreddingKind::Int32,
            Variant::Int64(_) => ShreddingKind::Int64,
            Variant::Float(_) => ShreddingKind::Float,
            Variant::Double(_) => ShreddingKind::Double,
            Variant::Decimal4(value) => ShreddingKind::Decimal {
                width: 4,
                scale: value.scale(),
            },
            Variant::Decimal8(value) => ShreddingKind::Decimal {
                width: 8,
                scale: value.scale(),
            },
            Variant::Decimal16(value) => ShreddingKind::Decimal {
                width: 16,
                scale: value.scale(),
            },
            Variant::Date(_) => ShreddingKind::Date,
            Variant::Time(_) => ShreddingKind::Time,
            Variant::TimestampMicros(_) => ShreddingKind::Timestamp {
                nanos: false,
                utc: true,
            },
            Variant::TimestampNtzMicros(_) => ShreddingKind::Timestamp {
                nanos: false,
                utc: false,
            },
            Variant::TimestampNanos(_) => ShreddingKind::Timestamp {
                nanos: true,
                utc: true,
            },
            Variant::TimestampNtzNanos(_) => ShreddingKind::Timestamp {
                nanos: true,
                utc: false,
            },
            Variant::Binary(_) => ShreddingKind::Binary,
            Variant::String(_) | Variant::ShortString(_) => ShreddingKind::String,
            Variant::Uuid(_) => ShreddingKind::Uuid,
            Variant::Object(object) => {
                if depth < MAX_SHREDDING_DEPTH {
                    for (name, value) in object.iter() {
                        let index = match self.fields.iter().position(|(seen, _)| seen == name) {
                            Some(index) => index,
                            None if self.fields.len() < MAX_SHREDDED_FIELDS => {
                                self.fields
                                    .push((name.to_string(), ShreddingShape::default()));
                                self.fields.len() - 1
                            }
                            None => continue,
                        };
                        self.fields[index].1.observe(&value, depth + 1);
                    }
                }
                ShreddingKind::Object
            }
            Variant::List(list) => {
                if depth < MAX_SHREDDING_DEPTH {
                    let element = self.element.get_or_insert_with(Default::default);
                    for value in list.iter() {
                        element.observe(&value, depth + 1);
                    }
                }
                ShreddingKind::List
            }
        };
        self.count(kind);
    }

    /// The most common type; DuckDB's rank breaks a tie. Decimals count as
    /// one type, and a path whose decimals differ in layout is not shredded.
    fn dominant_kind(&self) -> Option<ShreddingKind> {
        let mut totals: Vec<(u8, usize)> = Vec::new();
        for (kind, count) in &self.kinds {
            match totals.iter_mut().find(|(rank, _)| *rank == kind.rank()) {
                Some((_, total)) => *total += count,
                None => totals.push((kind.rank(), *count)),
            }
        }
        let (rank, _) = totals
            .into_iter()
            .max_by(|(rank, total), (other_rank, other_total)| {
                total.cmp(other_total).then(other_rank.cmp(rank))
            })?;
        let mut kinds = self
            .kinds
            .iter()
            .map(|(kind, _)| *kind)
            .filter(|kind| kind.rank() == rank);
        let kind = kinds.next()?;
        if kinds.next().is_some() {
            return None;
        }
        Some(kind)
    }

    fn data_type(&self) -> Option<DataType> {
        Some(match self.dominant_kind()? {
            ShreddingKind::Boolean => DataType::Boolean,
            ShreddingKind::Int8 => DataType::Int8,
            ShreddingKind::Int16 => DataType::Int16,
            ShreddingKind::Int32 => DataType::Int32,
            ShreddingKind::Int64 => DataType::Int64,
            ShreddingKind::Float => DataType::Float32,
            ShreddingKind::Double => DataType::Float64,
            ShreddingKind::Decimal { width, scale } => {
                let scale = i8::try_from(scale).ok()?;
                match width {
                    4 => DataType::Decimal32(9, scale),
                    8 => DataType::Decimal64(18, scale),
                    _ => DataType::Decimal128(38, scale),
                }
            }
            ShreddingKind::Date => DataType::Date32,
            ShreddingKind::Time => DataType::Time64(TimeUnit::Microsecond),
            ShreddingKind::Timestamp { nanos, utc } => DataType::Timestamp(
                if nanos {
                    TimeUnit::Nanosecond
                } else {
                    TimeUnit::Microsecond
                },
                utc.then(|| "UTC".into()),
            ),
            ShreddingKind::Binary => DataType::Binary,
            ShreddingKind::String => DataType::Utf8,
            ShreddingKind::Uuid => DataType::FixedSizeBinary(16),
            ShreddingKind::Object => {
                let fields = self
                    .fields
                    .iter()
                    .filter_map(|(name, shape)| {
                        Some(Field::new(name.as_str(), shape.data_type()?, true))
                    })
                    .collect::<Vec<_>>();
                if fields.is_empty() {
                    return None;
                }
                DataType::Struct(Fields::from(fields))
            }
            ShreddingKind::List => {
                let element = self.element.as_ref()?;
                DataType::List(Arc::new(Field::new("element", element.data_type()?, true)))
            }
        })
    }
}

/// Picks the type to shred a variant column to from its values: the most
/// common type at each path. A column without values is shredded to
/// `INTEGER`, as DuckDB does; `None` leaves a column whose values have no
/// shreddable shape unshredded.
pub(crate) fn infer_shredding_type(array: &ArrayRef) -> Result<Option<DataType>> {
    let array = canonical_variant_array(array)?;
    let variant = VariantArray::try_new(array.as_ref()).map_err(variant_error)?;
    let mut shape = ShreddingShape::default();
    for row in 0..variant.len() {
        if variant.is_valid(row) {
            let value = variant.try_value(row).map_err(variant_error)?;
            shape.observe(&value, 0);
        }
    }
    if shape.kinds.is_empty() {
        return Ok(Some(DataType::Int32));
    }
    Ok(shape.data_type())
}

/// Shreds a variant column to `shredding_type`, or leaves it unshredded.
/// Values that do not have that type stay in the `value` child.
pub(crate) fn shred_variant_array(
    array: &ArrayRef,
    shredding_type: Option<&DataType>,
) -> Result<ArrayRef> {
    let array = canonical_variant_array(array)?;
    let Some(shredding_type) = shredding_type else {
        return Ok(array);
    };
    let variant = VariantArray::try_new(array.as_ref()).map_err(variant_error)?;
    let shredded = shred_variant(&variant, shredding_type).map_err(variant_error)?;
    let shredded = StructArray::from(shredded);
    let originals = (0..variant.len())
        .map(|row| {
            variant
                .is_valid(row)
                .then(|| variant.try_value(row))
                .transpose()
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(variant_error)?;
    Ok(Arc::new(keep_exact_types(&shredded, &originals)?))
}

/// Moves the values `shred_variant` converted to a path's shredded type,
/// such as an `INTEGER` shredded to `BIGINT`, back to the path's `value`:
/// DuckDB shreds a value only to its own type, so a value keeps its type.
/// `originals` holds the value at each slot of `node`.
fn keep_exact_types(
    node: &StructArray,
    originals: &[Option<Variant<'_, '_>>],
) -> Result<StructArray> {
    let Some(typed_value) = node.column_by_name("typed_value") else {
        return Ok(node.clone());
    };
    let mut moved = Vec::new();
    let typed_value: ArrayRef = match typed_value.data_type() {
        DataType::Struct(fields) => {
            let object = typed_value.as_struct();
            let mut columns = Vec::with_capacity(fields.len());
            for (index, field) in fields.iter().enumerate() {
                let field_originals = originals
                    .iter()
                    .enumerate()
                    .map(|(slot, original)| match original {
                        Some(Variant::Object(original)) if object.is_valid(slot) => {
                            original.get(field.name())
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                let child = keep_exact_types(object.column(index).as_struct(), &field_originals)?;
                columns.push(Arc::new(child) as ArrayRef);
            }
            Arc::new(StructArray::try_new(
                fields.clone(),
                columns,
                object.nulls().cloned(),
            )?)
        }
        DataType::List(field) => {
            let list = typed_value.as_list::<i32>();
            let mut element_originals = vec![None; list.values().len()];
            for (slot, window) in list.value_offsets().windows(2).enumerate() {
                if let (true, Some(Variant::List(original))) =
                    (list.is_valid(slot), &originals[slot])
                {
                    for (position, value) in
                        (window[0] as usize..window[1] as usize).zip(original.iter())
                    {
                        element_originals[position] = Some(value);
                    }
                }
            }
            let elements = keep_exact_types(list.values().as_struct(), &element_originals)?;
            Arc::new(ListArray::try_new(
                Arc::clone(field),
                list.offsets().clone(),
                Arc::new(elements),
                list.nulls().cloned(),
            )?)
        }
        DataType::LargeList(_) | DataType::ListView(_) | DataType::LargeListView(_) => {
            return Ok(node.clone());
        }
        data_type => {
            moved = (0..node.len())
                .filter(|slot| {
                    typed_value.is_valid(*slot)
                        && originals[*slot]
                            .as_ref()
                            .is_some_and(|original| !has_shredded_type(original, data_type))
                })
                .collect::<Vec<_>>();
            if moved.is_empty() {
                return Ok(node.clone());
            }
            let mask = BooleanArray::from(
                (0..node.len())
                    .map(|slot| moved.binary_search(&slot).is_ok())
                    .collect::<Vec<_>>(),
            );
            nullif(typed_value.as_ref(), &mask)?
        }
    };
    let columns = node
        .fields()
        .iter()
        .zip(node.columns())
        .map(|(field, column)| match field.name().as_str() {
            "typed_value" => Ok(Arc::clone(&typed_value)),
            "value" if !moved.is_empty() => with_moved_values(column, &moved, originals),
            _ => Ok(Arc::clone(column)),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(StructArray::try_new(
        node.fields().clone(),
        columns,
        node.nulls().cloned(),
    )?)
}

/// Whether a value shredded to `data_type` keeps its own type.
fn has_shredded_type(value: &Variant<'_, '_>, data_type: &DataType) -> bool {
    match (value, data_type) {
        (Variant::BooleanTrue | Variant::BooleanFalse, DataType::Boolean)
        | (Variant::Int8(_), DataType::Int8)
        | (Variant::Int16(_), DataType::Int16)
        | (Variant::Int32(_), DataType::Int32)
        | (Variant::Int64(_), DataType::Int64)
        | (Variant::Float(_), DataType::Float32)
        | (Variant::Double(_), DataType::Float64)
        | (Variant::Date(_), DataType::Date32)
        | (Variant::Time(_), DataType::Time64(TimeUnit::Microsecond))
        | (Variant::TimestampMicros(_), DataType::Timestamp(TimeUnit::Microsecond, Some(_)))
        | (Variant::TimestampNtzMicros(_), DataType::Timestamp(TimeUnit::Microsecond, None))
        | (Variant::TimestampNanos(_), DataType::Timestamp(TimeUnit::Nanosecond, Some(_)))
        | (Variant::TimestampNtzNanos(_), DataType::Timestamp(TimeUnit::Nanosecond, None))
        | (Variant::Binary(_), DataType::Binary | DataType::LargeBinary | DataType::BinaryView)
        | (
            Variant::String(_) | Variant::ShortString(_),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        )
        | (Variant::Uuid(_), DataType::FixedSizeBinary(16)) => true,
        (Variant::Decimal4(value), DataType::Decimal32(_, scale)) => {
            i8::try_from(value.scale()).is_ok_and(|own| own == *scale)
        }
        (Variant::Decimal8(value), DataType::Decimal64(_, scale)) => {
            i8::try_from(value.scale()).is_ok_and(|own| own == *scale)
        }
        (Variant::Decimal16(value), DataType::Decimal128(_, scale)) => {
            i8::try_from(value.scale()).is_ok_and(|own| own == *scale)
        }
        _ => false,
    }
}

/// The `value` child with the original values of the `moved` slots, which
/// are primitives: their encoding does not refer to the metadata.
fn with_moved_values(
    value: &ArrayRef,
    moved: &[usize],
    originals: &[Option<Variant<'_, '_>>],
) -> Result<ArrayRef> {
    let encoded = |slot: usize| -> Option<Vec<u8>> {
        moved.binary_search(&slot).ok()?;
        let mut builder = VariantBuilder::new();
        builder.append_value(originals[slot].clone()?);
        Some(builder.finish().1)
    };
    let slots = 0..value.len();
    Ok(match value.data_type() {
        DataType::BinaryView => {
            let value = value.as_binary_view();
            Arc::new(BinaryViewArray::from_iter(slots.map(|slot| {
                encoded(slot).or_else(|| value.is_valid(slot).then(|| value.value(slot).to_vec()))
            })))
        }
        DataType::Binary => {
            let value = value.as_binary::<i32>();
            Arc::new(BinaryArray::from_iter(slots.map(|slot| {
                encoded(slot).or_else(|| value.is_valid(slot).then(|| value.value(slot).to_vec()))
            })))
        }
        DataType::LargeBinary => {
            let value = value.as_binary::<i64>();
            Arc::new(LargeBinaryArray::from_iter(slots.map(|slot| {
                encoded(slot).or_else(|| value.is_valid(slot).then(|| value.value(slot).to_vec()))
            })))
        }
        other => {
            return Err(DataFusionError::Internal(format!(
                "DuckLake shredded variant value of type {other}"
            )));
        }
    })
}

/// One shredded primitive path of a variant column, as a batch holds it.
#[derive(Debug)]
pub(crate) struct ShreddedPath {
    /// The path in DuckLake's notation: `root`, `element`, `"a"`,
    /// `"a".element` or `"a"."b"`.
    pub(crate) path: String,
    /// The names of the Parquet columns under the path, from the variant
    /// column down; `None` stands for the levels of a list.
    pub(crate) parquet_path: Vec<Option<String>>,
    /// The shredded values, one per slot at the path.
    pub(crate) values: ArrayRef,
    /// Which slots hold a shredded value; the others are NULL.
    pub(crate) present: Vec<bool>,
    /// Whether every value at the path is shredded or NULL. A value of another
    /// type is kept in the `value` child instead, and the shredded values
    /// then do not describe the path; a variant null there counts as NULL.
    pub(crate) complete: bool,
}

/// The shredded primitive paths of a shredded variant column.
pub(crate) fn shredded_paths(column_name: &str, array: &ArrayRef) -> Result<Vec<ShreddedPath>> {
    let array = array.as_struct();
    let present = (0..array.len()).map(|row| array.is_valid(row)).collect();
    let mut paths = Vec::new();
    collect_shredded_paths(
        String::new(),
        vec![Some(column_name.to_string())],
        array.column_by_name("value"),
        array.column_by_name("typed_value"),
        present,
        &mut paths,
    )?;
    Ok(paths)
}

fn collect_shredded_paths(
    path: String,
    mut parquet_path: Vec<Option<String>>,
    value: Option<&ArrayRef>,
    typed_value: Option<&ArrayRef>,
    parent_present: Vec<bool>,
    paths: &mut Vec<ShreddedPath>,
) -> Result<()> {
    let Some(typed_value) = typed_value else {
        return Ok(());
    };
    parquet_path.push(Some("typed_value".to_string()));
    let present = parent_present
        .iter()
        .enumerate()
        .map(|(slot, parent)| *parent && typed_value.is_valid(slot))
        .collect::<Vec<_>>();
    match typed_value.data_type() {
        DataType::Struct(fields) => {
            let object = typed_value.as_struct();
            for (index, field) in fields.iter().enumerate() {
                let child = object.column(index).as_struct();
                let child_path = join_variant_path(&path, &quote_variant_field(field.name()));
                let mut child_parquet_path = parquet_path.clone();
                child_parquet_path.push(Some(field.name().clone()));
                collect_shredded_paths(
                    child_path,
                    child_parquet_path,
                    child.column_by_name("value"),
                    child.column_by_name("typed_value"),
                    present.clone(),
                    paths,
                )?;
            }
        }
        DataType::List(_) | DataType::LargeList(_) => {
            // As in the Parquet column of the elements, a list that is NULL,
            // absent or empty holds one NULL element.
            let mut indices = Vec::new();
            let mut push_elements = |slot: usize, start: usize, end: usize| {
                if present[slot] && start < end {
                    indices.extend((start..end).map(|index| Some(index as u64)));
                } else {
                    indices.push(None);
                }
            };
            let elements = if let Some(list) = typed_value.as_list_opt::<i32>() {
                for (slot, window) in list.value_offsets().windows(2).enumerate() {
                    push_elements(slot, window[0] as usize, window[1] as usize);
                }
                list.values()
            } else {
                let list = typed_value.as_list::<i64>();
                for (slot, window) in list.value_offsets().windows(2).enumerate() {
                    push_elements(slot, window[0] as usize, window[1] as usize);
                }
                list.values()
            };
            let elements = take(elements.as_ref(), &UInt64Array::from(indices.clone()), None)?;
            let elements = elements.as_struct();
            let mut element_parquet_path = parquet_path;
            element_parquet_path.extend([None, None]);
            collect_shredded_paths(
                join_variant_path(&path, "element"),
                element_parquet_path,
                elements.column_by_name("value"),
                elements.column_by_name("typed_value"),
                indices.iter().map(Option::is_some).collect(),
                paths,
            )?;
        }
        _ => {
            let complete = value.is_none_or(|value| {
                parent_present.iter().enumerate().all(|(slot, parent)| {
                    !*parent || typed_value.is_valid(slot) || holds_variant_null(value, slot)
                })
            });
            paths.push(ShreddedPath {
                path: if path.is_empty() {
                    "root".to_string()
                } else {
                    path
                },
                parquet_path,
                values: Arc::clone(typed_value),
                present,
                complete,
            });
        }
    }
    Ok(())
}

/// Whether a `value` slot is empty or holds a variant null: DuckDB counts
/// both as a NULL of the path, which stays fully shredded.
fn holds_variant_null(value: &ArrayRef, slot: usize) -> bool {
    /// The encoding of a variant null: a primitive with type id 0.
    const VARIANT_NULL: &[u8] = &[0x00];
    if value.is_null(slot) {
        return true;
    }
    match value.data_type() {
        DataType::BinaryView => value.as_binary_view().value(slot) == VARIANT_NULL,
        DataType::Binary => value.as_binary::<i32>().value(slot) == VARIANT_NULL,
        DataType::LargeBinary => value.as_binary::<i64>().value(slot) == VARIANT_NULL,
        _ => false,
    }
}

fn join_variant_path(parent: &str, component: &str) -> String {
    if parent.is_empty() {
        component.to_string()
    } else {
        format!("{parent}.{component}")
    }
}

/// An object field in a variant path, quoted as DuckLake writes it.
pub(crate) fn quote_variant_field(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn variant_error(err: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Plan(format!("DuckLake variant value: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Metadata with an empty dictionary, then the value `Int8(5)`.
    const INT8_FIVE: &[u8] = &[0x01, 0x00, 0x00, 0x0c, 0x05];

    #[test]
    fn splits_inlined_values() {
        let array: ArrayRef = Arc::new(BinaryArray::from(vec![Some(INT8_FIVE), None]));
        let variant = canonical_variant_array(&array).unwrap();
        assert_eq!(variant.data_type(), &variant_data_type());
        let variant = variant.as_struct();
        assert!(variant.is_null(1));
        assert_eq!(
            variant.column(0).as_binary_view().value(0),
            &[0x01, 0x00, 0x00]
        );
        assert_eq!(variant.column(1).as_binary_view().value(0), &[0x0c, 0x05]);
    }

    #[test]
    fn measures_metadata_with_a_dictionary() {
        // Dictionary of "a" and "bc" with one-byte offsets.
        let metadata = [0x01, 0x02, 0x00, 0x01, 0x03, b'a', b'b', b'c'];
        let mut bytes = metadata.to_vec();
        bytes.extend_from_slice(&[0x0c, 0x01]);
        assert_eq!(variant_metadata_len(&bytes).unwrap(), metadata.len());
        assert!(variant_metadata_len(&metadata[..6]).is_err());
    }
}
