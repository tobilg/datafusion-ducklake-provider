//! SQL planning that keeps the variant type where DataFusion would drop it:
//! in `MAP(...)` column types and when indexing a list of variants.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{DFSchema, Result, TableReference, plan_err};
use datafusion::functions_nested::extract::ArrayElement;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::planner::{
    ContextProvider, ExprPlanner, PlannerResult, RawFieldAccessExpr, TypePlanner,
};
use datafusion::logical_expr::{
    AggregateUDF, ColumnarValue, Documentation, Expr, ExprSchemable, GetFieldAccess,
    HigherOrderUDF, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TableSource, WindowUDF,
};
use datafusion::sql::parser::DFParser;
use datafusion::sql::planner::{PlannerContext, SqlToRel};
use datafusion::sql::sqlparser::ast::DataType as SQLDataType;

/// Whether a field holds a variant: a struct with the Parquet Variant
/// extension type.
fn is_variant_field(field: &Field) -> bool {
    field
        .metadata()
        .get("ARROW:extension:name")
        .is_some_and(|name| name == "arrow.parquet.variant")
}

/// Plans `MAP(K, V)` when `K` or `V` holds a variant, which DataFusion
/// plans without the extension type of its key and value; every other type
/// goes to the planner it wraps.
#[derive(Debug)]
pub(crate) struct VariantMapTypePlanner {
    inner: Option<Arc<dyn TypePlanner>>,
}

impl VariantMapTypePlanner {
    pub(crate) fn new(inner: Option<Arc<dyn TypePlanner>>) -> Self {
        Self { inner }
    }

    /// The field DataFusion plans for `sql_type`, through this planner.
    fn field_of(&self, sql_type: &SQLDataType) -> Result<FieldRef> {
        let planner = Arc::new(Self {
            inner: self.inner.clone(),
        });
        let provider = TypeOnlyContextProvider {
            type_planner: planner,
            options: ConfigOptions::default(),
        };
        let expr = DFParser::parse_sql_into_expr(&format!("TRY_CAST(NULL AS {sql_type})"))?;
        let planned = SqlToRel::new(&provider).sql_to_expr(
            expr.expr,
            &DFSchema::empty(),
            &mut PlannerContext::new(),
        )?;
        match planned {
            Expr::TryCast(cast) => Ok(cast.field),
            other => plan_err!("cannot plan the type {sql_type}: {other}"),
        }
    }
}

fn sql_type_holds_variant(sql_type: &SQLDataType) -> bool {
    match sql_type {
        SQLDataType::Custom(name, _) => name.0.last().is_some_and(|part| {
            part.as_ident()
                .is_some_and(|ident| ident.value.eq_ignore_ascii_case("variant"))
        }),
        SQLDataType::Map(key, value, _) => {
            sql_type_holds_variant(key) || sql_type_holds_variant(value)
        }
        // Lists and structs keep the extension type of their fields.
        _ => false,
    }
}

impl TypePlanner for VariantMapTypePlanner {
    fn plan_type_field(&self, sql_type: &SQLDataType) -> Result<Option<FieldRef>> {
        if let SQLDataType::Map(key, value, _) = sql_type
            && (sql_type_holds_variant(key) || sql_type_holds_variant(value))
        {
            let key = self.field_of(key)?;
            let value = self.field_of(value)?;
            let entries = Fields::from(vec![
                key.as_ref().clone().with_name("key").with_nullable(false),
                value
                    .as_ref()
                    .clone()
                    .with_name("value")
                    .with_nullable(true),
            ]);
            let entries = Field::new("entries", DataType::Struct(entries), false);
            return Ok(Some(Arc::new(Field::new(
                "",
                DataType::Map(Arc::new(entries), false),
                true,
            ))));
        }
        match &self.inner {
            Some(inner) => inner.plan_type_field(sql_type),
            None => Ok(None),
        }
    }
}

/// A context with no tables or functions, for planning a type alone.
struct TypeOnlyContextProvider {
    type_planner: Arc<dyn TypePlanner>,
    options: ConfigOptions,
}

impl ContextProvider for TypeOnlyContextProvider {
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
        plan_err!("no table {name} while planning a type")
    }

    fn get_type_planner(&self) -> Option<Arc<dyn TypePlanner>> {
        Some(Arc::clone(&self.type_planner))
    }

    fn get_function_meta(&self, _name: &str) -> Option<Arc<ScalarUDF>> {
        None
    }

    fn get_higher_order_meta(&self, _name: &str) -> Option<Arc<HigherOrderUDF>> {
        None
    }

    fn get_aggregate_meta(&self, _name: &str) -> Option<Arc<AggregateUDF>> {
        None
    }

    fn get_window_meta(&self, _name: &str) -> Option<Arc<WindowUDF>> {
        None
    }

    fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> {
        None
    }

    fn options(&self) -> &ConfigOptions {
        &self.options
    }

    fn udf_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn higher_order_function_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn udaf_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn udwf_names(&self) -> Vec<String> {
        Vec::new()
    }
}

/// DataFusion's `array_element` that keeps the field of a variant element,
/// so `l[1]` on a list of variants is a variant.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct VariantArrayElement {
    inner: ArrayElement,
}

impl VariantArrayElement {
    pub(crate) fn udf() -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::new_from_impl(Self {
            inner: ArrayElement::new(),
        }))
    }
}

/// The variant element field of a list type, if it has one.
fn variant_element(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(element) | DataType::LargeList(element) if is_variant_field(element) => {
            Some(element)
        }
        _ => None,
    }
}

impl ScalarUDFImpl for VariantArrayElement {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.inner.schema_name(args)
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if let Some(element) = args
            .arg_fields
            .first()
            .and_then(|list| variant_element(list.data_type()))
        {
            return Ok(Arc::new(
                element
                    .as_ref()
                    .clone()
                    .with_name(self.name())
                    .with_nullable(true),
            ));
        }
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// Plans `l[i]` on a list of variants as [`VariantArrayElement`]. It has to
/// come before DataFusion's planner of nested types, which plans every list
/// index as `array_element`.
#[derive(Debug)]
pub(crate) struct VariantListIndexPlanner;

impl ExprPlanner for VariantListIndexPlanner {
    fn plan_field_access(
        &self,
        expr: RawFieldAccessExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawFieldAccessExpr>> {
        let RawFieldAccessExpr { expr, field_access } = expr;
        if let GetFieldAccess::ListIndex { key } = &field_access
            && let Ok((_, field)) = expr.to_field(schema)
            && variant_element(field.data_type()).is_some()
        {
            return Ok(PlannerResult::Planned(Expr::ScalarFunction(
                ScalarFunction::new_udf(VariantArrayElement::udf(), vec![expr, *key.clone()]),
            )));
        }
        Ok(PlannerResult::Original(RawFieldAccessExpr {
            expr,
            field_access,
        }))
    }
}
