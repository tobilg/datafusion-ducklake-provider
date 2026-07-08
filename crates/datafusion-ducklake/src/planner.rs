use std::fmt::{self, Debug};
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{Column, DFSchemaRef, Result};
use datafusion::logical_expr::{Expr, LogicalPlan, Projection};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionContext;

use crate::provider::{
    DUCKLAKE_VIRTUAL_SCHEMA_METADATA_KEY, DUCKLAKE_VIRTUAL_SCHEMA_METADATA_VALUE,
    VIRTUAL_COLUMN_NAMES,
};

/// Registers the analyzer rule required for DuckLake hidden virtual columns.
///
/// DataFusion binds explicit column references and expands `*` from the same
/// provider schema. DuckLake virtual columns are different: they are addressable
/// by name, but hidden from wildcard expansion. The current integration models
/// this by registering a virtual-visible table provider and then using this
/// analyzer rule to remove only wildcard-expanded virtual columns from
/// projections.
pub fn register_ducklake_virtual_column_analyzer(ctx: &SessionContext) {
    ctx.add_analyzer_rule(Arc::new(DuckLakeVirtualColumnAnalyzer));
}

#[derive(Clone, Default)]
pub struct DuckLakeVirtualColumnAnalyzer;

impl Debug for DuckLakeVirtualColumnAnalyzer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckLakeVirtualColumnAnalyzer").finish()
    }
}

impl AnalyzerRule for DuckLakeVirtualColumnAnalyzer {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(strip_virtual_columns_from_projection)
            .data()
    }

    fn name(&self) -> &str {
        "ducklake_virtual_column_analyzer"
    }
}

fn strip_virtual_columns_from_projection(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Projection(projection) = plan else {
        return Ok(Transformed::no(plan));
    };

    let Some(physical_len) = virtual_schema_physical_len(projection.input.schema()) else {
        return Ok(Transformed::no(LogicalPlan::Projection(projection)));
    };

    let input_len = projection.input.schema().fields().len();
    let mut stripped = Vec::with_capacity(projection.expr.len());
    let mut changed = false;
    let mut index = 0;
    while index < projection.expr.len() {
        if expression_slice_matches_full_input(&projection.expr[index..], projection.input.schema())
        {
            stripped.extend(projection.expr[index..index + physical_len].iter().cloned());
            index += input_len;
            changed = true;
        } else {
            stripped.push(projection.expr[index].clone());
            index += 1;
        }
    }

    if !changed {
        return Ok(Transformed::no(LogicalPlan::Projection(projection)));
    }

    let rewritten = Projection::try_new(stripped, projection.input)?;
    Ok(Transformed::yes(LogicalPlan::Projection(rewritten)))
}

fn expression_slice_matches_full_input(exprs: &[Expr], schema: &DFSchemaRef) -> bool {
    let fields = schema.fields();
    if exprs.len() < fields.len() {
        return false;
    }

    exprs
        .iter()
        .take(fields.len())
        .enumerate()
        .all(|(index, expr)| match expr {
            Expr::Column(column) => column == &Column::from(schema.qualified_field(index)),
            _ => false,
        })
}

fn virtual_schema_physical_len(schema: &DFSchemaRef) -> Option<usize> {
    let metadata = schema.metadata();
    if metadata
        .get(DUCKLAKE_VIRTUAL_SCHEMA_METADATA_KEY)
        .map(String::as_str)
        != Some(DUCKLAKE_VIRTUAL_SCHEMA_METADATA_VALUE)
    {
        return None;
    }

    let fields = schema.fields();
    let virtual_len = VIRTUAL_COLUMN_NAMES.len();
    if fields.len() < virtual_len {
        return None;
    }

    let physical_len = fields.len() - virtual_len;
    let has_expected_suffix = fields[physical_len..]
        .iter()
        .map(|field| field.name().as_str())
        .eq(VIRTUAL_COLUMN_NAMES);
    has_expected_suffix.then_some(physical_len)
}
