//! Projection pruning through the nodes that join a sub-plan back to the rows
//! it was seeded with.

use super::*;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::optimizer::optimize_projections::OptimizeProjections;
use datafusion::optimizer::{OptimizerContext, OptimizerRule};

#[test]
fn optional_match_projection_pruning_narrows_only_the_sub_plan() {
    // outer: var_0 {node_id, name}; sub-plan: var_1 {node_id, payload,
    // extra}, joined on node_id, keeping payload and extra.
    let outer = scan_plan(
        0,
        vec![
            Field::new("node_id", DataType::UInt64, false),
            Field::new("name", DataType::Utf8, true),
        ],
    );
    let optional = scan_plan(
        1,
        vec![
            Field::new("node_id", DataType::UInt64, false),
            Field::new("payload", DataType::Utf8, true),
            Field::new("extra", DataType::Int64, true),
        ],
    );
    let node = OptionalMatchNode::new(outer, optional, vec![(0, 0)], vec![1, 2]);
    // Output: var_0.node_id, var_0.name, var_1.payload, var_1.extra. A
    // parent reading only `extra` needs the whole outer input and, of the
    // sub-plan, its join key and `extra`.
    assert_eq!(
        UserDefinedLogicalNodeCore::necessary_children_exprs(&node, &[3]),
        Some(vec![vec![0, 1], vec![0, 2]])
    );

    let plan = LogicalPlanBuilder::from(wrap(node))
        .project(vec![Expr::Column(datafusion::common::Column::new(
            Some(TableReference::bare("var_1")),
            "extra",
        ))])
        .unwrap()
        .build()
        .unwrap();
    let pruned = OptimizeProjections::new()
        .rewrite(plan, &OptimizerContext::new())
        .unwrap()
        .data;
    let LogicalPlan::Projection(projection) = &pruned else {
        panic!("projection stays on top: {pruned}");
    };
    let LogicalPlan::Extension(extension) = projection.input.as_ref() else {
        panic!("optional match below the projection: {pruned}");
    };
    let pruned_node = extension
        .node
        .as_any()
        .downcast_ref::<OptionalMatchNode>()
        .expect("OptionalMatchNode");
    let names = |plan: &LogicalPlan| -> Vec<String> {
        plan.schema()
            .iter()
            .map(|(qualifier, field)| {
                format!("{}.{}", qualifier.map_or("", |q| q.table()), field.name())
            })
            .collect()
    };
    // The outer input is untouched; the sub-plan lost `payload`.
    assert_eq!(names(&pruned_node.outer), ["var_0.node_id", "var_0.name"]);
    assert_eq!(
        names(&pruned_node.optional),
        ["var_1.node_id", "var_1.extra"]
    );
    // The key and the kept column are re-resolved against the pruned sub-plan.
    assert_eq!(pruned_node.join_keys, vec![(0, 0)]);
    assert_eq!(pruned_node.inner_keep_idx, vec![1]);
    let output = wrap(pruned_node.clone());
    assert_eq!(
        names(&output),
        ["var_0.node_id", "var_0.name", "var_1.extra"]
    );
    assert!(output.schema().field(2).is_nullable());
}

#[test]
fn anchored_expansion_projection_pruning_narrows_only_the_expansion() {
    // input: var_0 {node_id, name}; expansion: var_1 {node_id, payload,
    // extra}, joined on node_id, keeping payload and extra.
    let input = scan_plan(
        0,
        vec![
            Field::new("node_id", DataType::UInt64, false),
            Field::new("name", DataType::Utf8, true),
        ],
    );
    let expansion = scan_plan(
        1,
        vec![
            Field::new("node_id", DataType::UInt64, false),
            Field::new("payload", DataType::Utf8, true),
            Field::new("extra", DataType::Int64, true),
        ],
    );
    let node = AnchoredExpansionNode::new(input, expansion, vec![(0, 0)], vec![1, 2], 7);
    assert_eq!(
        UserDefinedLogicalNodeCore::necessary_children_exprs(&node, &[3]),
        Some(vec![vec![0, 1], vec![0, 2]])
    );

    let plan = LogicalPlanBuilder::from(wrap(node))
        .project(vec![Expr::Column(datafusion::common::Column::new(
            Some(TableReference::bare("var_1")),
            "extra",
        ))])
        .unwrap()
        .build()
        .unwrap();
    let pruned = OptimizeProjections::new()
        .rewrite(plan, &OptimizerContext::new())
        .unwrap()
        .data;
    let LogicalPlan::Projection(projection) = &pruned else {
        panic!("projection stays on top: {pruned}");
    };
    let LogicalPlan::Extension(extension) = projection.input.as_ref() else {
        panic!("anchored expansion below the projection: {pruned}");
    };
    let pruned_node = extension
        .node
        .as_any()
        .downcast_ref::<AnchoredExpansionNode>()
        .expect("AnchoredExpansionNode");
    let names = |plan: &LogicalPlan| -> Vec<String> {
        plan.schema()
            .iter()
            .map(|(qualifier, field)| {
                format!("{}.{}", qualifier.map_or("", |q| q.table()), field.name())
            })
            .collect()
    };
    assert_eq!(names(&pruned_node.input), ["var_0.node_id", "var_0.name"]);
    assert_eq!(
        names(&pruned_node.expansion),
        ["var_1.node_id", "var_1.extra"]
    );
    assert_eq!(pruned_node.join_keys, vec![(0, 0)]);
    assert_eq!(pruned_node.expansion_keep_idx, vec![1]);
    assert_eq!(pruned_node.seed, 7);
    assert_eq!(
        names(&wrap(pruned_node.clone())),
        ["var_0.node_id", "var_0.name", "var_1.extra"]
    );
}
