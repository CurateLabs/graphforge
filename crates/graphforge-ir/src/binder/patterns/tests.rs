use super::super::tests::{empty_state, expect_bind_error, make_binder};
use super::super::{BindError, BindErrorKind, Binder, BinderState, VarKind};
use crate::catalog::RuntimeCatalog;
use crate::composition_binding::{CompositionBindingContext, CompositionBindingLimits};
use crate::expr::{BinaryOpKind, IrExpr, IrLiteral};
use crate::plan::{GraphOp, GraphPlan, OntologyMode, PATTERN_COMPREHENSION_VALUE_ALIAS};
use crate::{ExprId, VarId};
use graphforge_ast::{AstClause, BinaryOpKind as AstBinOp, Expr, Literal};
use graphforge_core::TypeId;
use graphforge_cypher::parse;
use graphforge_ontology::composition::{CompositionLimits, compile_legacy_single_ontology};
use graphforge_ontology::{
    EntityTypeDef, OntologyCompiler, OntologyDoc, OntologyHandle, OntologyLoader, RelationTypeDef,
    SemanticFlags,
};
use graphforge_value::{EntityTypeId, RuntimeEntityId};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

#[test]
fn advisory_runtime_entity_label_is_tagged_away_from_ontology_zero() {
    let doc = OntologyLoader::load_yaml(std::io::Cursor::new(
        b"\
ontology_id: people
version: \"v1\"
entity_types:
  - name: Person
    abstract: false
relation_types: []
properties: []
constraints: []
migrations: []
",
    ))
    .unwrap();
    let ontology = OntologyHandle::new(OntologyCompiler::compile(&doc).unwrap());
    assert_eq!(ontology.entity_type_id("Person"), Some(TypeId(0)));

    let catalog = Arc::new(Mutex::new(RuntimeCatalog::new()));
    let binder = Binder::new(
        Some(ontology.clone()),
        Arc::clone(&catalog),
        OntologyMode::Advisory,
    );
    let plan = binder
        .bind(&parse("MATCH (n:Ghost) RETURN n").unwrap())
        .expect("advisory Ghost bind");
    let ghost_ty = plan
        .ops
        .iter()
        .find_map(|op| match op {
            GraphOp::NodeScan { ty: Some(ty), .. } => Some(*ty),
            _ => None,
        })
        .expect("NodeScan");
    assert_eq!(
        ghost_ty,
        EntityTypeId::runtime(RuntimeEntityId::new(0).unwrap())
    );
    assert_ne!(ghost_ty, EntityTypeId::ontology(TypeId(0)).unwrap());
    assert_eq!(
        catalog.lock().unwrap().intern_label("Ghost").unwrap().get(),
        0
    );
}

#[test]
fn exploratory_unknown_label_succeeds() {
    let (binder, catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a:UnknownLabel)-[:UNKNOWN_REL]->(b) RETURN a").unwrap();
    let plan = binder.bind(&ast).expect("exploratory bind should succeed");

    assert!(
        plan.ops
            .iter()
            .any(|op| matches!(op, GraphOp::NodeScan { .. }))
    );
    let cat = catalog.lock().unwrap();
    assert!(cat.contains_entity_type("UnknownLabel"));
    assert!(cat.relation_types().contains(&"UNKNOWN_REL"));
}

#[test]
fn fixed_pattern_predicate_lowers_to_exists() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (n) WHERE (n)-[:REL]->() RETURN n").unwrap();
    let plan = binder.bind(&ast).expect("pattern predicate binds");

    let exists = plan
        .ops
        .iter()
        .find_map(|op| match op {
            GraphOp::Exists { child, negated } => Some((child, negated)),
            _ => None,
        })
        .expect("pattern predicate should lower to Exists");
    assert!(!*exists.1);
    assert!(
        exists
            .0
            .ops
            .iter()
            .any(|op| matches!(op, GraphOp::Expand { .. })),
        "child plan must match the relationship pattern"
    );
}

#[test]
fn relationship_uniqueness_spans_every_pattern_of_one_match() {
    // openCypher relationship isomorphism holds across the comma-separated
    // patterns of one MATCH clause, not just within each path (#1887 D6).
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a)-[r1]->(b)-[r2]->(c), (x)-[r3]->(y) RETURN a").unwrap();
    let plan = binder.bind(&ast).expect("pattern binds");

    let constraints: Vec<_> = plan
        .ops
        .iter()
        .filter_map(|op| match op {
            GraphOp::RelationshipUnique { edge, prior_edges } => Some((*edge, prior_edges.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(constraints.len(), 2);
    assert_eq!(constraints[0].1.len(), 1);
    assert_eq!(constraints[1].1.len(), 2, "r3 must differ from r1 and r2");
}

#[test]
fn relationship_uniqueness_restarts_at_each_match_clause() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a)-[r1]->(b) MATCH (x)-[r2]->(y) RETURN a").unwrap();
    let plan = binder.bind(&ast).expect("pattern binds");
    assert!(
        !plan
            .ops
            .iter()
            .any(|op| matches!(op, GraphOp::RelationshipUnique { .. })),
        "separate MATCH clauses do not constrain each other"
    );
}

#[test]
fn relationship_uniqueness_uses_declared_type_overlap() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let uniqueness = |query: &str| {
        let plan = binder
            .bind(&parse(query).unwrap())
            .unwrap_or_else(|errors| panic!("{query}: {errors:?}"));
        plan.ops
            .iter()
            .filter_map(|op| match op {
                GraphOp::RelationshipUnique { edge, prior_edges } => {
                    Some((*edge, prior_edges.clone()))
                }
                _ => None,
            })
            .collect::<Vec<_>>()
    };

    assert!(uniqueness("MATCH (a)<-[:X]-(b)<-[:Y]-(c) RETURN a").is_empty());
    assert_eq!(
        uniqueness("MATCH (a)-[:X]->(b)-[:X]->(c) RETURN a").len(),
        1
    );
    assert_eq!(
        uniqueness("MATCH (a)-[:X|Y]->(b)-[:Y]->(c) RETURN a").len(),
        1
    );
    assert_eq!(
        uniqueness("MATCH (a)-[:X|Y]->(b)-[:Z]->(c) RETURN a").len(),
        1,
        "an alternation has no single resolved type id, so it keeps the check"
    );
    assert_eq!(uniqueness("MATCH (a)-[:X]->(b)-[]->(c) RETURN a").len(), 1);

    let three_hop_query = "MATCH (a)-[:X]->(b)-[:Y]->(c)-[:X]->(d) RETURN a";
    let three_hops = uniqueness(three_hop_query);
    assert_eq!(three_hops.len(), 1);
    let plan = binder
        .bind(&parse(three_hop_query).unwrap())
        .expect("three-hop pattern binds");
    let first_edge = plan.ops.iter().find_map(|op| match op {
        GraphOp::Expand { edge, .. } => Some(*edge),
        _ => None,
    });
    assert_eq!(
        three_hops[0].1,
        vec![first_edge.expect("first relationship expansion")],
        "the third hop must compare only with the first X hop"
    );
}

#[test]
fn relationship_uniqueness_compares_resolved_type_ids_for_qualified_names() {
    let doc = OntologyDoc {
        label: None,
        description: None,
        license: None,
        version_order: None,
        forked_from: None,
        ontology_id: "https://example.test/ex".into(),
        version: "1".into(),
        entity_types: vec![EntityTypeDef {
            name: "Person".into(),
            r#abstract: false,
            parent: None,
        }],
        relation_types: vec![RelationTypeDef {
            name: "knows".into(),
            src: "Person".into(),
            dst: "Person".into(),
            inverse: None,
            semantic: SemanticFlags::default(),
        }],
        properties: vec![],
        constraints: vec![],
        migrations: vec![],
    };
    let composition = Arc::new(
        compile_legacy_single_ontology(&doc, false, CompositionLimits::default())
            .expect("compile test composition"),
    );
    let context = Arc::new(CompositionBindingContext::new(
        composition,
        vec![],
        CompositionBindingLimits::default(),
    ));
    let catalog = Arc::new(Mutex::new(RuntimeCatalog::new()));
    let binder = Binder::new(None, catalog, OntologyMode::Strict).with_composition(context);
    let query = "MATCH (a)-[:knows]->(b)-[:`ex:knows`]->(c) RETURN a";
    let plan = binder
        .bind(&parse(query).unwrap())
        .expect("qualified and unqualified spellings resolve");
    assert_eq!(
        plan.ops
            .iter()
            .filter(|op| matches!(op, GraphOp::RelationshipUnique { .. }))
            .count(),
        1,
        "equal resolved relation type IDs must retain RelationshipUnique"
    );
}

#[test]
fn reusing_a_relationship_variable_across_patterns_of_one_match_is_rejected() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a)-[r]->(b), (b)-[r]->(c) RETURN a").unwrap();
    let errors = binder
        .bind(&ast)
        .expect_err("one relationship cannot bind two pattern positions");
    assert!(
        errors
            .iter()
            .any(|error| error.message.contains("RelationshipUniquenessViolation")),
        "{errors:?}"
    );
}

#[test]
fn simple_existential_subquery_allows_child_local_variables() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast =
        parse("MATCH (n) WHERE exists { (n)-[r]->(m) WHERE type(r) = 'REL' } RETURN n").unwrap();
    let plan = binder.bind(&ast).expect("existential subquery binds");

    let child = plan
        .ops
        .iter()
        .find_map(|op| match op {
            GraphOp::Exists { child, negated } => {
                assert!(!negated);
                Some(child)
            }
            _ => None,
        })
        .expect("expected Exists op");
    assert!(
        child
            .ops
            .iter()
            .any(|op| matches!(op, GraphOp::Expand { .. }))
    );
    assert!(
        child
            .ops
            .iter()
            .any(|op| matches!(op, GraphOp::Filter { .. }))
    );
}

#[test]
fn full_existential_correlation_is_scope_aware() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let correlated =
        parse("MATCH (n) WHERE exists { MATCH (m) WHERE m.prop = n.prop RETURN true } RETURN n")
            .unwrap();
    binder
        .bind(&correlated)
        .expect("an outer variable used only in a child expression must bind");

    let shadowed = parse("MATCH (n) WHERE exists { WITH 1 AS n RETURN n } RETURN n").unwrap();
    let errors = binder
        .bind(&shadowed)
        .expect_err("a child-local alias must not count as outer correlation");
    assert!(
        errors.iter().any(|error| {
            error.kind == BindErrorKind::UndeclaredVariable
                && error
                    .message
                    .contains("must reference at least one outer variable")
        }),
        "expected uncorrelated-subquery error, got {errors:?}"
    );
}

#[test]
fn negated_pattern_predicate_lowers_to_anti_exists() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (n) WHERE NOT (n)-[:REL]-() RETURN n").unwrap();
    let plan = binder.bind(&ast).expect("negated pattern predicate binds");

    assert!(
        plan.ops
            .iter()
            .any(|op| { matches!(op, GraphOp::Exists { negated: true, .. }) })
    );
}

#[test]
fn multi_type_pattern_predicate_lowers_to_union_exists() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (n), (m) WHERE (n)-[:REL1|REL2]-(m) RETURN n").unwrap();
    let plan = binder.bind(&ast).expect("multi-type predicate binds");

    let inputs = plan
        .ops
        .iter()
        .find_map(|op| match op {
            GraphOp::Exists { child, .. } => match child.ops.as_slice() {
                [GraphOp::Union { inputs, .. }] => Some(inputs),
                _ => None,
            },
            _ => None,
        })
        .expect("multi-type predicate should lower to union-backed Exists");
    assert_eq!(inputs.len(), 2);
}

#[test]
fn or_pattern_predicate_lowers_to_union_exists() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (n) WHERE (n)-[:REL1]-() OR (n)-[:REL2]-() RETURN n").unwrap();
    let plan = binder.bind(&ast).expect("OR predicate binds");

    let inputs = plan
        .ops
        .iter()
        .find_map(|op| match op {
            GraphOp::Exists { child, .. } => match child.ops.as_slice() {
                [GraphOp::Union { inputs, .. }] => Some(inputs),
                _ => None,
            },
            _ => None,
        })
        .expect("OR predicate should lower to union-backed Exists");
    assert_eq!(inputs.len(), 2);
}

#[test]
fn pattern_predicate_rejects_new_named_variables() {
    expect_bind_error(
        "MATCH (n) WHERE (n)-[r]->() RETURN n",
        BindErrorKind::UndeclaredVariable,
    );
    expect_bind_error(
        "MATCH (n) WHERE (n)-->(m) RETURN n",
        BindErrorKind::UndeclaredVariable,
    );
}

#[test]
fn pattern_predicate_rejects_named_path_binding() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let mut ast = parse("MATCH (n) WHERE (n)-[:REL]->() RETURN n").unwrap();
    let AstClause::Match(m) = &mut ast.clauses[0] else {
        panic!("expected MATCH clause");
    };
    let where_clause = m.where_clause.as_mut().expect("expected WHERE");
    let Expr::PatternPredicate(pp) = &mut where_clause.predicate else {
        panic!("expected pattern predicate");
    };
    pp.pattern.var = Some("p".into());

    let errs = binder
        .bind(&ast)
        .expect_err("predicate-local path binding should fail");
    assert!(
        errs.iter()
            .any(|err| err.kind == BindErrorKind::UndeclaredVariable),
        "expected undeclared path binding error, got {errs:?}"
    );
}

#[test]
fn var_length_pattern_predicate_rejects_relationship_properties() {
    expect_bind_error(
        "MATCH (n) WHERE (n)-[:REL* {k: 1}]->() RETURN n",
        BindErrorKind::InvalidArgument,
    );
}

#[test]
fn pattern_predicate_rejects_uncorrelated_patterns() {
    expect_bind_error(
        "MATCH (n) WHERE ()-[:REL]->() RETURN n",
        BindErrorKind::UndeclaredVariable,
    );
}

#[test]
fn named_pattern_comprehension_binds_correlated_child_projection() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (n) RETURN [p = (n)-[:REL]->() | p] AS paths").unwrap();
    let plan = binder.bind(&ast).expect("pattern comprehension binds");

    let (child, output) = plan
        .ops
        .iter()
        .find_map(|op| match op {
            GraphOp::PatternComprehension { child, output } => Some((child, output)),
            _ => None,
        })
        .expect("expected a PatternComprehension op");
    assert!(
        child
            .ops
            .iter()
            .any(|op| matches!(op, GraphOp::Expand { .. }))
    );
    let projection = child
        .ops
        .last()
        .and_then(|op| match op {
            GraphOp::Project { items, .. } => items.first(),
            _ => None,
        })
        .expect("child must end with one value projection");
    assert_eq!(
        projection.alias.as_deref(),
        Some(PATTERN_COMPREHENSION_VALUE_ALIAS)
    );
    assert!(matches!(
        child.exprs.get(projection.expr),
        IrExpr::FunctionCall { name, .. } if name == "_path_struct"
    ));
    let outer_projection = plan
        .ops
        .iter()
        .rev()
        .find_map(|op| match op {
            GraphOp::Project { items, .. } => items.first(),
            _ => None,
        })
        .expect("outer RETURN must project the collected result");
    assert!(matches!(
        plan.exprs.get(outer_projection.expr),
        IrExpr::VarRef(var) if var == output
    ));
}

#[test]
fn pattern_comprehension_binds_local_node_and_relationship_properties() {
    for query in [
        "MATCH (n) RETURN [(n)-[:REL]->(b) | b.name] AS names",
        "MATCH (n) RETURN [(n)-[r:REL]->() | r.name] AS names",
    ] {
        let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
        let ast = parse(query).unwrap();
        let plan = binder.bind(&ast).expect("local projection binds");
        let child = plan
            .ops
            .iter()
            .find_map(|op| match op {
                GraphOp::PatternComprehension { child, .. } => Some(child),
                _ => None,
            })
            .expect("expected a PatternComprehension op");
        let projection = child
            .ops
            .last()
            .and_then(|op| match op {
                GraphOp::Project { items, .. } => items.first(),
                _ => None,
            })
            .expect("child must end with a projection");
        assert!(matches!(
            child.exprs.get(projection.expr),
            IrExpr::PropertyAccess { .. }
        ));
    }
}

#[test]
fn pattern_comprehension_binds_filter_and_variable_length_match() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast =
        parse("MATCH (n) RETURN [(n)-[r:REL*]->(b) WHERE b.ok = true | b] AS matches").unwrap();
    let plan = binder
        .bind(&ast)
        .expect("filtered var-length comprehension binds");
    let child = plan
        .ops
        .iter()
        .find_map(|op| match op {
            GraphOp::PatternComprehension { child, .. } => Some(child),
            _ => None,
        })
        .expect("expected a PatternComprehension op");

    assert!(child.ops.iter().any(|op| {
        matches!(
            op,
            GraphOp::Expand {
                min_hops: 1,
                max_hops: None,
                ..
            }
        )
    }));
    assert!(
        child
            .ops
            .iter()
            .any(|op| matches!(op, GraphOp::Filter { .. }))
    );
    assert!(matches!(child.ops.last(), Some(GraphOp::Project { .. })));
}

#[test]
fn pattern_comprehension_local_variables_do_not_leak() {
    expect_bind_error(
        "MATCH (n) RETURN [(n)-->(b) | b] AS matches, b",
        BindErrorKind::UndeclaredVariable,
    );
}

#[test]
fn pattern_comprehension_in_list_element_scope_lifts_to_graph_op() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (n) RETURN [x IN [n] | [(x)-->() | x]] AS nested").unwrap();
    let plan = binder
        .bind(&ast)
        .expect("bind nested pattern comprehension");
    let lifted = plan.ops.iter().find_map(|op| match op {
        GraphOp::ListElementPatternComprehension { child, .. } => Some(child),
        _ => None,
    });
    let child = lifted.expect("list-element graph operation");
    assert!(matches!(child.ops.last(), Some(GraphOp::Project { .. })));
}

#[test]
fn bare_graph_value_where_predicate_is_rejected() {
    expect_bind_error(
        "MATCH (n) WHERE (n) RETURN n",
        BindErrorKind::InvalidArgument,
    );
}

#[test]
fn bare_path_value_where_predicate_is_rejected() {
    expect_bind_error(
        "MATCH p = (n)-[:REL]->() WHERE p RETURN p",
        BindErrorKind::InvalidArgument,
    );
}

#[test]
fn with_where_pattern_predicate_lowers_after_with() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (n) WITH n WHERE (n)-[:REL]->() RETURN n").unwrap();
    let plan = binder.bind(&ast).expect("WITH pattern predicate binds");

    let with_idx = plan
        .ops
        .iter()
        .position(|op| matches!(op, GraphOp::With { .. }))
        .expect("WITH should lower to a With op");
    let exists_idx = plan
        .ops
        .iter()
        .position(|op| matches!(op, GraphOp::Exists { .. }))
        .expect("WITH WHERE pattern predicate should lower to Exists");
    assert!(
        with_idx < exists_idx,
        "WITH projection must run before its pattern predicate"
    );
}

// -----------------------------------------------------------------------
// Variable-kind conflict validation (#956, VariableTypeConflict)
// -----------------------------------------------------------------------

/// Bind and assert the query is REJECTED with a `VariableKindConflict`.
fn expect_kind_conflict(query: &str) {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse(query).expect("parse");
    let errs = binder
        .bind(&ast)
        .expect_err(&format!("expected a kind conflict for: {query}"));
    assert!(
        errs.iter()
            .any(|e| e.kind == BindErrorKind::VariableKindConflict),
        "expected VariableKindConflict for {query}, got {errs:?}"
    );
}

#[test]
fn relationship_var_reused_as_node_conflicts() {
    // A relationship variable used as a node pattern is a VariableTypeConflict.
    for q in [
        "MATCH ()-[r]-() MATCH (r) RETURN r",
        "MATCH ()-[r]->() MATCH (r) RETURN r",
        "MATCH (), ()-[r]-() MATCH (r) RETURN r",
    ] {
        expect_kind_conflict(q);
    }
}

#[test]
fn path_var_reused_as_node_conflicts() {
    // A (single-segment) path variable reused as a node pattern conflicts.
    expect_kind_conflict("MATCH r = ()-[]-() MATCH (r) RETURN r");
}

#[test]
fn scalar_aliases_reused_as_pattern_entities_conflict() {
    expect_kind_conflict("WITH 42 AS n MATCH (n) RETURN n");
    expect_kind_conflict("WITH true AS r MATCH ()-[r]->() RETURN r");
    expect_kind_conflict("MATCH (n) WITH collect(n) AS users MATCH (users)-[:R]->() RETURN users");
}

#[test]
fn runtime_polymorphic_pattern_values_remain_bindable() {
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    for query in [
        "WITH null AS a OPTIONAL MATCH p = (a)-[r]->() RETURN relationships(p)",
        "MATCH (a) WITH collect(a) AS nodes UNWIND nodes AS n MATCH (n) RETURN n",
    ] {
        let ast = parse(query).expect("parse");
        binder
            .bind(&ast)
            .unwrap_or_else(|errors| panic!("expected clean bind for {query}: {errors:?}"));
    }
}

#[test]
fn compatible_variable_reuse_is_accepted() {
    // Guardrail: re-using a variable with the SAME kind, distinct variables,
    // and WITH-rescoping must all still bind cleanly (no false conflict).
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    for q in [
        "MATCH (a) MATCH (a) RETURN a",              // node reused as node
        "MATCH (a), (b) RETURN a, b",                // distinct node vars
        "MATCH (a)-[r]->(b), (b)-[s]->(c) RETURN a", // b: dst then src, both nodes
        "MATCH (a) WITH a MATCH (b) RETURN a, b",    // WITH-rescoped
        "MATCH (a) CREATE (a)-[:R]->(b)",            // matched node referenced in CREATE
    ] {
        let ast = parse(q).expect("parse");
        binder
            .bind(&ast)
            .unwrap_or_else(|e| panic!("expected clean bind for {q}, got {e:?}"));
    }
}

#[test]
fn relationship_var_reused_with_different_type_adds_false_filter() {
    // A relationship variable forwarded through WITH keeps its known type.
    // Reusing it with a different known type is a valid match that returns no
    // rows; encode that independently of whether the edge scan schema carries
    // a `rel_type_name` column.
    let (binder, _catalog) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH ()-[r:T]->() WITH r MATCH ()-[r:Y]->() RETURN r").expect("parse");
    let plan = binder.bind(&ast).expect("bind");

    let has_false_filter = plan.ops.iter().any(|op| match op {
        GraphOp::Filter { predicate } => {
            matches!(
                plan.exprs.get(*predicate),
                IrExpr::Literal(IrLiteral::Bool(false))
            )
        }
        _ => false,
    });

    assert!(
        has_false_filter,
        "reusing a known relationship variable with a different type should filter to no rows"
    );
}

#[test]
fn advisory_unknown_label_produces_warnings() {
    let catalog = Arc::new(Mutex::new(RuntimeCatalog::new()));
    let binder = Binder::new(None, Arc::clone(&catalog), OntologyMode::Advisory);
    let ast = parse("MATCH (a:UnknownLabel) RETURN a").unwrap();

    let mut state = BinderState {
        vars: HashMap::new(),
        path_vars: HashMap::new(),
        node_vars: HashMap::new(),
        edge_vars: HashMap::new(),
        edge_rel_names: HashMap::new(),
        scalar_list_edges: HashSet::new(),
        var_kinds: HashMap::new(),
        node_lists: HashMap::new(),
        next_var: 0,
        builder: GraphPlan::builder("openCypher").ontology_mode(OntologyMode::Advisory),
        errors: Vec::new(),
        warnings: Vec::new(),
        captured_pattern_comprehensions: None,
        existential_depth: 0,
        standalone_call: false,
    };
    for clause in &ast.clauses {
        binder.lower_clause(clause, &mut state);
    }

    assert!(
        !state.warnings.is_empty(),
        "advisory mode should produce warnings"
    );
    assert!(
        state.errors.is_empty(),
        "advisory mode should not produce errors"
    );
    assert!(
        state
            .warnings
            .iter()
            .any(|w| w.kind == BindErrorKind::UnknownLabel)
    );
}

#[test]
fn strict_unknown_label_produces_error() {
    let (binder, _) = make_binder(OntologyMode::Strict);
    let ast = parse("MATCH (a:UnknownLabel) RETURN a").unwrap();
    let result = binder.bind(&ast);
    assert!(result.is_err());
    let errors = result.unwrap_err();
    assert!(errors.iter().any(|e| e.kind == BindErrorKind::UnknownLabel));
}

#[test]
fn omitted_restrictions_bind_but_failed_names_never_produce_wildcard_plans() {
    let (binder, catalog) = make_binder(OntologyMode::Strict);
    let plan = binder
        .bind(&parse("MATCH (a)-[r]->(b) RETURN a").unwrap())
        .unwrap();
    assert!(
        plan.ops
            .iter()
            .any(|op| matches!(op, GraphOp::NodeScan { ty: None, .. }))
    );
    assert!(
        plan.ops
            .iter()
            .any(|op| matches!(op, GraphOp::Expand { rel_ty: None, .. }))
    );
    let before = catalog.lock().unwrap().to_record_batch();
    for (query, kind) in [
        (
            "MATCH (a:MissingLabel) RETURN a",
            BindErrorKind::UnknownLabel,
        ),
        (
            "MATCH (a)-[:MISSING_RELATION]->(b) RETURN a",
            BindErrorKind::UnknownRelationType,
        ),
    ] {
        let errors = binder
            .bind(&parse(query).unwrap())
            .expect_err("failed resolution cannot become unrestricted syntax");
        assert!(errors.iter().any(|error| error.kind == kind));
        assert_eq!(catalog.lock().unwrap().to_record_batch(), before);
    }
}

#[test]
fn fixed_hop_with_known_relation_emits_expand() {
    use graphforge_ontology::{
        EntityTypeDef, OntologyCompiler, OntologyDoc, OntologyHandle, RelationTypeDef,
        SemanticFlags,
    };

    let doc = OntologyDoc {
        label: None,
        description: None,
        license: None,
        version_order: None,
        forked_from: None,
        ontology_id: "test".into(),
        version: "1.0".into(),
        entity_types: vec![
            EntityTypeDef {
                name: "Person".into(),
                r#abstract: false,
                parent: None,
            },
            EntityTypeDef {
                name: "Organization".into(),
                r#abstract: false,
                parent: None,
            },
        ],
        relation_types: vec![RelationTypeDef {
            name: "WORKS_AT".into(),
            src: "Person".into(),
            dst: "Organization".into(),
            inverse: None,
            semantic: SemanticFlags::default(),
        }],
        properties: vec![],
        constraints: vec![],
        migrations: vec![],
    };
    let runtime = OntologyCompiler::compile(&doc).unwrap();
    let handle = OntologyHandle::new(runtime);
    let catalog = Arc::new(Mutex::new(RuntimeCatalog::new()));
    let binder = Binder::new(Some(handle), catalog, OntologyMode::Strict);

    let ast = parse("MATCH (a:Person)-[:WORKS_AT]->(b:Organization) RETURN a").unwrap();
    let plan = binder.bind(&ast).expect("known ontology should succeed");

    // A fixed single hop lowers to a single `Expand` carrying both node vars
    // and the resolved relation type — never a bare edge scan (#718).
    let expand = plan.ops.iter().find_map(|op| match op {
        GraphOp::Expand {
            rel_ty,
            min_hops,
            max_hops,
            ..
        } => Some((rel_ty, *min_hops, *max_hops)),
        _ => None,
    });
    let (rel_ty, min_hops, max_hops) = expand.expect("fixed hop should emit Expand");
    assert!(
        rel_ty.is_some(),
        "WORKS_AT should resolve to a relation type"
    );
    assert_eq!((min_hops, max_hops), (1, Some(1)), "fixed hop is 1..1");
    assert!(
        !plan
            .ops
            .iter()
            .any(|op| matches!(op, GraphOp::TypedEdgeScan { .. } | GraphOp::EdgeScan { .. }))
    );
}

#[test]
fn wildcard_fixed_hop_emits_untyped_expand() {
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a)-[r]->(b) RETURN r").unwrap();
    let plan = binder.bind(&ast).expect("wildcard bind should succeed");

    // An untyped fixed hop is still an `Expand` (rel_ty None), not an
    // EdgeScan, so the source/destination nodes stay connected (#718).
    let expand = plan.ops.iter().find_map(|op| match op {
        GraphOp::Expand {
            rel_ty,
            min_hops,
            max_hops,
            ..
        } => Some((rel_ty, *min_hops, *max_hops)),
        _ => None,
    });
    let (rel_ty, min_hops, max_hops) = expand.expect("wildcard hop should emit Expand");
    assert!(rel_ty.is_none(), "wildcard hop has no relation type");
    assert_eq!((min_hops, max_hops), (1, Some(1)));
    assert!(
        !plan
            .ops
            .iter()
            .any(|op| matches!(op, GraphOp::TypedEdgeScan { .. } | GraphOp::EdgeScan { .. }))
    );
}

#[test]
fn inline_node_property_emits_filter() {
    // #748: an inline property map becomes a Filter over the scanned node.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a:Person {name:'Alice'}) RETURN a.name").unwrap();
    let plan = binder.bind(&ast).unwrap();
    assert!(
        plan.ops
            .iter()
            .any(|op| matches!(op, GraphOp::NodeScan { .. })),
        "scan present"
    );
    assert!(
        plan.ops
            .iter()
            .any(|op| matches!(op, GraphOp::Filter { .. })),
        "inline property must emit a Filter"
    );
}

#[test]
fn inline_multi_property_emits_single_filter() {
    // Multiple inline properties AND-combine into one Filter op.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a:Person {name:'Alice', age:30}) RETURN a.name").unwrap();
    let plan = binder.bind(&ast).unwrap();
    let filters = plan
        .ops
        .iter()
        .filter(|op| matches!(op, GraphOp::Filter { .. }))
        .count();
    assert_eq!(filters, 1, "multi-property map → one AND-ed Filter");
}

#[test]
fn node_without_inline_properties_emits_no_filter() {
    // Regression: a property-free node pattern must not add a spurious Filter.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a:Person) RETURN a.name").unwrap();
    let plan = binder.bind(&ast).unwrap();
    assert!(
        !plan
            .ops
            .iter()
            .any(|op| matches!(op, GraphOp::Filter { .. })),
        "no inline properties → no Filter"
    );
}

#[test]
fn inline_rel_property_emits_filter() {
    // #750: an inline relationship-property map becomes a Filter over the
    // just-expanded edge, mirroring the node case (#748).
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a:Person)-[r:KNOWS {since:2020}]->(b:Person) RETURN b.name").unwrap();
    let plan = binder.bind(&ast).unwrap();
    assert!(
        plan.ops
            .iter()
            .any(|op| matches!(op, GraphOp::Expand { .. })),
        "expand present"
    );
    assert!(
        plan.ops
            .iter()
            .any(|op| matches!(op, GraphOp::Filter { .. })),
        "inline relationship property must emit a Filter"
    );
}

#[test]
fn inline_multi_rel_property_emits_single_filter() {
    // Multiple inline rel properties AND-combine into one Filter op.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a:Person)-[r:KNOWS {since:2020, weight:5}]->(b:Person) RETURN b.name")
        .unwrap();
    let plan = binder.bind(&ast).unwrap();
    let filters = plan
        .ops
        .iter()
        .filter(|op| matches!(op, GraphOp::Filter { .. }))
        .count();
    assert_eq!(filters, 1, "multi-property rel map → one AND-ed Filter");
}

#[test]
fn rel_without_inline_properties_emits_no_filter() {
    // Regression: a property-free relationship must not add a spurious Filter.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN b.name").unwrap();
    let plan = binder.bind(&ast).unwrap();
    assert!(
        !plan
            .ops
            .iter()
            .any(|op| matches!(op, GraphOp::Filter { .. })),
        "no inline rel properties → no Filter"
    );
}

#[test]
fn inline_property_on_var_length_rel_emits_all_filter() {
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast =
        parse("MATCH (a:Person)-[r:KNOWS*1..2 {since:2020}]->(b:Person) RETURN b.name").unwrap();
    let plan = binder.bind(&ast).unwrap();
    let predicate = plan.ops.iter().find_map(|op| match op {
        GraphOp::Filter { predicate } => Some(*predicate),
        _ => None,
    });
    assert!(
        predicate.is_some_and(|predicate| matches!(
            plan.exprs.get(predicate),
            IrExpr::Quantifier {
                kind: graphforge_ast::QuantifierKind::All,
                ..
            }
        )),
        "variable-length relationship properties require an all() filter"
    );
}

// -----------------------------------------------------------------------
// Named path variables (#754)
// -----------------------------------------------------------------------

/// Bind `query` and return the errors (panics if the bind succeeds).
fn bind_errors(query: &str) -> Vec<BindError> {
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse(query).unwrap();
    binder
        .bind(&ast)
        .expect_err("bind should fail for this query")
}

#[test]
fn path_var_functions_bind_with_anonymous_edge() {
    // The binder allocates an anon VarId for `[*1..2]`, so the rewrites
    // have an edge var to target even without `[r:...]`.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse(
        "MATCH p = (a:Person)-[*1..2]->(b) \
             RETURN nodes(p) AS ns, relationships(p) AS rs, length(p) AS l",
    )
    .unwrap();
    binder.bind(&ast).expect("path functions should bind");
}

#[test]
fn path_function_on_non_path_falls_through() {
    // `length(r)` on a var-length edge var keeps its generic lowering and
    // `nodes(a)` on a node var stays a generic function call — neither is
    // intercepted by the path rewrite.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH (a)-[r:KNOWS*1..2]->(b) RETURN length(r) AS l, nodes(a) AS ns").unwrap();
    let plan = binder.bind(&ast).expect("bind succeeds");
    let names: Vec<&str> = (0..plan.exprs.len())
        .filter_map(
            |i| match plan.exprs.get(ExprId(u32::try_from(i).unwrap())) {
                IrExpr::FunctionCall { name, .. } => Some(name.as_str()),
                _ => None,
            },
        )
        .collect();
    assert!(names.contains(&"length"), "generic length kept: {names:?}");
    assert!(names.contains(&"nodes"), "generic nodes kept: {names:?}");
    assert!(
        !names.contains(&"_path_nodes"),
        "no path rewrite without a path var: {names:?}"
    );
}

#[test]
fn bare_path_var_binds_to_path_struct() {
    // `RETURN p` rewrites to `_path_struct(<nodes>, <relationships>)`.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH p = (a)-[:KNOWS*1..2]->(b) RETURN p").unwrap();
    let plan = binder.bind(&ast).expect("bare path value binds");
    let has_struct = (0..plan.exprs.len()).any(|i| {
        matches!(
            plan.exprs.get(ExprId(u32::try_from(i).unwrap())),
            IrExpr::FunctionCall { name, .. } if name == "_path_struct"
        )
    });
    assert!(has_struct, "RETURN p must rewrite to _path_struct");
}

#[test]
fn multi_segment_path_var_composes_path_functions() {
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse(
        "MATCH p = (a)-[:KNOWS]->(b)-[:KNOWS]->(c) \
             RETURN length(p), nodes(p), relationships(p)",
    )
    .unwrap();
    let plan = binder.bind(&ast).expect("multi-segment path binds");
    let add_count = (0..plan.exprs.len())
        .map(|index| plan.exprs.get(ExprId(index as u32)))
        .filter(|expr| {
            matches!(
                expr,
                IrExpr::BinaryOp {
                    op: BinaryOpKind::Add,
                    ..
                }
            )
        })
        .count();
    assert!(add_count >= 3, "each path function composes its segments");
}

#[test]
fn fixed_segment_path_functions_bind() {
    // A fixed single hop composes from scalar edge/node columns:
    // length → _path_fixed_length, nodes → _node_struct_list,
    // relationships → _rel_struct_list.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse(
        "MATCH p = (a)-[:KNOWS]->(b) \
             RETURN length(p) AS l, nodes(p) AS ns, relationships(p) AS rs",
    )
    .unwrap();
    let plan = binder.bind(&ast).expect("fixed path functions bind");
    let names: Vec<&str> = (0..plan.exprs.len())
        .filter_map(
            |i| match plan.exprs.get(ExprId(u32::try_from(i).unwrap())) {
                IrExpr::FunctionCall { name, .. } => Some(name.as_str()),
                _ => None,
            },
        )
        .collect();
    for expected in [
        "_path_fixed_length",
        "_node_struct_list",
        "_rel_struct_list",
    ] {
        assert!(names.contains(&expected), "missing {expected}: {names:?}");
    }
}

#[test]
fn explicit_one_hop_routes_as_fixed_segment() {
    // `*1..1` goes to the relational join (no list column), so the path
    // rewrite must treat it as a fixed segment too.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse("MATCH p = (a)-[:KNOWS*1..1]->(b) RETURN length(p) AS l").unwrap();
    let plan = binder.bind(&ast).expect("explicit 1..1 binds as fixed");
    let has_fixed = (0..plan.exprs.len()).any(|i| {
        matches!(
            plan.exprs.get(ExprId(u32::try_from(i).unwrap())),
            IrExpr::FunctionCall { name, .. } if name == "_path_fixed_length"
        )
    });
    assert!(
        has_fixed,
        "explicit *1..1 must use the fixed-segment rewrite"
    );
}

#[test]
fn path_var_name_conflict_is_rejected() {
    let errors = bind_errors("MATCH p = (p)-[:KNOWS*1..2]->(b) RETURN length(p)");
    assert!(
        errors
            .iter()
            .any(|e| matches!(e.kind, BindErrorKind::DuplicateVariable)),
        "expected DuplicateVariable, got {errors:?}"
    );
}

#[test]
fn optional_match_path_var_functions_bind() {
    // path_vars introduced inside OPTIONAL MATCH must propagate to the
    // outer scope so a later RETURN can rewrite against them.
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse(
        "MATCH (a:Person) \
             OPTIONAL MATCH p = (a)-[:KNOWS*1..2]->(b) \
             RETURN nodes(p) AS ns, length(p) AS l",
    )
    .unwrap();
    binder.bind(&ast).expect("optional path functions bind");
}

#[test]
fn exact_zero_embedded_pattern_predicate_shape_is_rejected() {
    let ast = parse("MATCH (n) WHERE (n)-->(m) RETURN n").unwrap();
    let AstClause::Match(match_clause) = &ast.clauses[0] else {
        panic!("expected MATCH clause")
    };
    let where_clause = match_clause.where_clause.as_ref().expect("inline WHERE");
    let predicate = Expr::BinaryOp(graphforge_ast::BinaryOp {
        op: AstBinOp::Eq,
        left: Box::new(where_clause.predicate.clone()),
        right: Box::new(Expr::Literal(Literal::Bool(true, where_clause.span))),
        span: where_clause.span,
    });
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let mut state = empty_state(OntologyMode::Exploratory);
    state.vars.insert("n".into(), VarId(0));
    state.node_vars.insert(VarId(0), None);
    state.var_kinds.insert(VarId(0), VarKind::Node);
    binder.lower_where_predicate(&predicate, predicate.span(), &mut state);
    assert!(state.errors.iter().any(|error| {
        error.kind == BindErrorKind::InvalidArgument
            && error
                .message
                .contains("supported only as single-relationship")
    }));
}

#[test]
fn exact_zero_nested_pattern_comprehension_cardinality_is_rejected() {
    let query = "MATCH (a) RETURN [x IN nodes([(a)-->(b) | a]) | [(x)-->(c) | c] + [(x)-->(d) | d]] AS values";
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let errors = binder
        .bind(&parse(query).unwrap())
        .expect_err("one list comprehension cannot capture multiple child patterns");
    assert!(
        errors.iter().any(|error| {
            error.kind == BindErrorKind::InvalidArgument
                && error
                    .message
                    .contains("exactly one nested pattern comprehension")
        }),
        "errors={errors:?}"
    );
}

// -----------------------------------------------------------------------
// OPTIONAL MATCH anchoring on a bound node (#1984)
// -----------------------------------------------------------------------

fn bind_plan(query: &str) -> GraphPlan {
    let (binder, _) = make_binder(OntologyMode::Exploratory);
    let ast = parse(query).unwrap();
    binder.bind(&ast).expect("query binds")
}

/// The ops of the first `OPTIONAL MATCH` child plan together with the
/// variables the enclosing query had already bound before it.
fn optional_child(query: &str) -> (Vec<GraphOp>, Vec<VarId>) {
    let plan = bind_plan(query);
    let mut outer = Vec::new();
    for op in &plan.ops {
        match op {
            GraphOp::NodeScan { var, .. } => outer.push(*var),
            // A node carried through `WITH` is bound under its output variable.
            GraphOp::With { items, .. } | GraphOp::Project { items, .. } => {
                outer.extend(items.iter().filter_map(|item| item.out_var));
            }
            GraphOp::Optional { child } => return (child.ops.clone(), outer),
            _ => {}
        }
    }
    panic!("query has no OPTIONAL MATCH");
}

/// Variables a scan introduces from nothing: scans of a variable that is
/// neither bound by the enclosing query nor reached by an earlier expansion.
/// A scan like this is the full node scan that the lowering cross-joins with
/// the outer rows.
fn unanchored_scans(ops: &[GraphOp], outer: &[VarId]) -> Vec<VarId> {
    let mut bound: HashSet<VarId> = outer.iter().copied().collect();
    let mut fresh = Vec::new();
    for op in ops {
        match op {
            GraphOp::NodeScan { var, .. } => {
                if bound.insert(*var) {
                    fresh.push(*var);
                }
            }
            GraphOp::Expand { src, dst, .. } => {
                assert!(
                    bound.contains(src),
                    "expand source {src:?} is not bound yet"
                );
                bound.insert(*dst);
            }
            _ => {}
        }
    }
    fresh
}

fn expands(ops: &[GraphOp]) -> Vec<(VarId, VarId, crate::Direction, u16, Option<u16>)> {
    ops.iter()
        .filter_map(|op| match op {
            GraphOp::Expand {
                src,
                dst,
                dir,
                min_hops,
                max_hops,
                ..
            } => Some((*src, *dst, *dir, *min_hops, *max_hops)),
            _ => None,
        })
        .collect()
}

#[test]
fn optional_match_expands_from_a_bound_last_node() {
    let (ops, outer) =
        optional_child("MATCH (f:Forum) OPTIONAL MATCH (p:Post)<-[:CONTAINER_OF]-(f) RETURN f, p");
    let f = outer[0];
    assert!(
        matches!(ops.first(), Some(GraphOp::NodeScan { var, ty: None }) if *var == f),
        "the OPTIONAL MATCH starts at the bound node: {ops:?}"
    );
    assert!(unanchored_scans(&ops, &outer).is_empty(), "{ops:?}");
    // `(p)<-[:CONTAINER_OF]-(f)` read from `f` is an outgoing hop to `p`.
    let hops = expands(&ops);
    assert_eq!(hops.len(), 1);
    assert_eq!((hops[0].0, hops[0].2), (f, crate::Direction::Out));
    // The new node keeps its label filter, applied after the hop.
    assert!(
        ops.iter()
            .any(|op| matches!(op, GraphOp::NodeScan { var, ty: Some(_) } if *var == hops[0].1)),
        "{ops:?}"
    );
}

#[test]
fn optional_match_reverses_direction_for_each_hop() {
    // `(friend)<-[:HAS_CREATOR]-(post)<-[:CONTAINER_OF]-(forum)` with only
    // `forum` bound reads as `(forum)-[:CONTAINER_OF]->(post)-[:HAS_CREATOR]->(friend)`.
    let (ops, outer) = optional_child(
        "MATCH (forum:Forum) WITH forum \
         OPTIONAL MATCH (friend)<-[:HAS_CREATOR]-(post)<-[:CONTAINER_OF]-(forum) \
         WHERE friend.id = 7 \
         RETURN forum, post",
    );
    // The `WITH forum` output is the last outer variable.
    let forum = *outer.last().unwrap();
    assert!(
        matches!(ops.first(), Some(GraphOp::NodeScan { var, .. }) if *var == forum),
        "{ops:?}"
    );
    assert!(unanchored_scans(&ops, &outer).is_empty(), "{ops:?}");
    let hops = expands(&ops);
    assert_eq!(hops.len(), 2);
    assert_eq!(hops[0].0, forum);
    assert_eq!(
        hops[1].0, hops[0].1,
        "the second hop continues from the first"
    );
    assert!(
        hops.iter().all(|h| h.2 == crate::Direction::Out),
        "{hops:?}"
    );
    // The WHERE stays inside the OPTIONAL MATCH.
    assert!(ops.iter().any(|op| matches!(op, GraphOp::Filter { .. })));
}

#[test]
fn optional_match_keeps_undirected_hops_undirected() {
    let (ops, outer) =
        optional_child("MATCH (f:Forum) OPTIONAL MATCH (p)-[:KNOWS]-(f) RETURN f, p");
    assert!(unanchored_scans(&ops, &outer).is_empty(), "{ops:?}");
    let hops = expands(&ops);
    assert_eq!(hops.len(), 1);
    assert_eq!(hops[0].0, outer[0]);
    assert_eq!(hops[0].2, crate::Direction::Undirected);
}

#[test]
fn optional_match_splits_a_pattern_at_a_bound_middle_node() {
    // `(a)<-[:R]-(f)-[:S]->(b)` with `f` bound is two hops from `f`:
    // `(f)-[:R]->(a)` and `(f)-[:S]->(b)`.
    let (ops, outer) = optional_child(
        "MATCH (f:Forum) OPTIONAL MATCH (a:Post)<-[:R]-(f)-[:S]->(b:Tag) RETURN f, a, b",
    );
    let f = outer[0];
    assert!(unanchored_scans(&ops, &outer).is_empty(), "{ops:?}");
    let hops = expands(&ops);
    assert_eq!(hops.len(), 2);
    assert!(hops.iter().all(|h| h.0 == f), "{hops:?}");
    assert_eq!(
        hops.iter().map(|h| h.2).collect::<Vec<_>>(),
        vec![crate::Direction::Out, crate::Direction::Out]
    );
    // The bound node's own labels and properties are not re-applied to the
    // second half, and the first half does not re-apply them either.
    let scans_of_f = ops
        .iter()
        .filter(|op| matches!(op, GraphOp::NodeScan { var, .. } if *var == f))
        .count();
    assert_eq!(scans_of_f, 2, "{ops:?}");
}

#[test]
fn optional_match_with_a_var_length_hop_expands_from_the_bound_node() {
    let (ops, outer) =
        optional_child("MATCH (f:Forum) OPTIONAL MATCH (a)-[:KNOWS*1..2]->(f) RETURN f, a");
    assert!(unanchored_scans(&ops, &outer).is_empty(), "{ops:?}");
    let hops = expands(&ops);
    assert_eq!(hops.len(), 1);
    assert_eq!(
        hops[0],
        (outer[0], hops[0].1, crate::Direction::In, 1, Some(2))
    );
}

#[test]
fn optional_match_starting_at_the_bound_node_is_unchanged() {
    let (ops, outer) =
        optional_child("MATCH (f:Forum) OPTIONAL MATCH (f)-[:R]->(p:Post) RETURN f, p");
    assert!(
        matches!(ops.first(), Some(GraphOp::NodeScan { var, .. }) if *var == outer[0]),
        "{ops:?}"
    );
    let hops = expands(&ops);
    assert_eq!(hops.len(), 1);
    assert_eq!((hops[0].0, hops[0].2), (outer[0], crate::Direction::Out));
}

#[test]
fn optional_match_without_a_bound_node_is_unchanged() {
    let (ops, outer) =
        optional_child("MATCH (f:Forum) OPTIONAL MATCH (a:Post)-[:R]->(b) RETURN f, a");
    // Nothing is bound, so the pattern still starts with a scan of `a`; `b`
    // is reached by the hop.
    assert_eq!(unanchored_scans(&ops, &outer).len(), 1, "{ops:?}");
    let hops = expands(&ops);
    assert_eq!(hops.len(), 1);
    assert_eq!(hops[0].2, crate::Direction::Out);
}

#[test]
fn optional_match_keeps_patterns_the_rewrite_cannot_reverse() {
    for query in [
        // A named path would list its nodes in the other order.
        "MATCH (f:Forum) OPTIONAL MATCH p = (a)-[:R]->(f) RETURN f, p",
        // A named variable-length relationship would list its edges in the
        // other order.
        "MATCH (f:Forum) OPTIONAL MATCH (a)-[r:R*1..2]->(f) RETURN f, r",
        // A property that reads another variable depends on binding order.
        "MATCH (f:Forum) OPTIONAL MATCH (a {k: f.k})-[:R]->(f) RETURN f, a",
        "MATCH (f:Forum) OPTIONAL MATCH (a)-[:R {k: f.k}]->(f) RETURN f, a",
    ] {
        let (ops, outer) = optional_child(query);
        assert!(
            !unanchored_scans(&ops, &outer).is_empty(),
            "{query} should keep its written order: {ops:?}"
        );
    }
}

/// The scan of the clause's first variable and the variables bound by the
/// plain MATCH ops of `plan` up to the first scan that introduces nothing.
fn first_scan(plan: &GraphPlan) -> VarId {
    plan.ops
        .iter()
        .find_map(|op| match op {
            GraphOp::NodeScan { var, .. } => Some(*var),
            _ => None,
        })
        .expect("the plan scans a node")
}

#[test]
fn match_starts_an_unfiltered_head_at_the_bound_node() {
    // `(a:Post)<-[:R]-(f)` with `f` bound reads as `(f)-[:R]->(a:Post)`: the
    // label of `a` filters the hop's rows instead of a scan of every post.
    let plan = bind_plan("MATCH (f:Forum) MATCH (a:Post)<-[:R]-(f) RETURN f, a");
    let f = first_scan(&plan);
    assert_eq!(unanchored_scans(&plan.ops, &[]), vec![f], "{:?}", plan.ops);
    let hops = expands(&plan.ops);
    assert_eq!(hops.len(), 1);
    assert_eq!((hops[0].0, hops[0].2), (f, crate::Direction::Out));
}

#[test]
fn match_keeps_a_head_with_an_inline_property_map_as_written() {
    // A property map makes the head a selective scan, which may be cheaper
    // than every relationship of the bound node, so it stays first.
    for query in [
        "MATCH (f:Forum) MATCH (a:Post {id: 1})<-[:R]-(f) RETURN f, a",
        "MATCH (f:Forum) MATCH (a {id: $id})-[:R]->(b)-[:S]->(f) RETURN f, a",
    ] {
        let plan = bind_plan(query);
        let hops = expands(&plan.ops);
        assert_ne!(hops[0].0, first_scan(&plan), "{query}: {:?}", plan.ops);
        assert_eq!(
            unanchored_scans(&plan.ops, &[]).len(),
            2,
            "{query} keeps its head scan: {:?}",
            plan.ops
        );
    }
}

#[test]
fn match_lowers_a_pattern_with_a_bound_node_before_one_without() {
    // The BI17 shape in miniature: `(person)<-..-(message)` mentions no bound
    // node, `(message)-[:HAS_TAG]->(tag)` mentions the bound tag. The tag hop
    // is lowered first, from the tag, and the person hop then starts at the
    // message it bound, so no pattern crosses a scan with the tag row.
    let plan = bind_plan(
        "MATCH (tag:Tag {name: 'x'}), \
         (person:Person)<-[:HAS_CREATOR]-(message)-[:REPLY_OF*0..]->(post:Post), \
         (message)-[:HAS_TAG]->(tag) \
         RETURN person, post",
    );
    let tag = first_scan(&plan);
    assert_eq!(
        unanchored_scans(&plan.ops, &[]),
        vec![tag],
        "{:?}",
        plan.ops
    );
    let hops = expands(&plan.ops);
    assert_eq!(hops.len(), 3, "{:?}", plan.ops);
    // tag <-[:HAS_TAG]- message, message -[:HAS_CREATOR]-> person,
    // message -[:REPLY_OF*0..]-> post.
    assert_eq!((hops[0].0, hops[0].2), (tag, crate::Direction::In));
    let message = hops[0].1;
    assert_eq!((hops[1].0, hops[1].2), (message, crate::Direction::Out));
    assert_eq!((hops[2].0, hops[2].3, hops[2].4), (message, 0, None));
}

#[test]
fn match_lowers_first_the_pattern_that_reaches_a_shared_node_in_fewer_hops() {
    // `forum` and `comment` are bound; both remaining patterns reach `message`.
    // The reply reaches it in one hop, the membership path in two, so the
    // reply binds `message` and the membership path then closes onto it.
    let plan = bind_plan(
        "MATCH (forum:Forum), (comment:Comment) \
         MATCH (forum)-[:HAS_MEMBER]->(member)<-[:HAS_CREATOR]-(message), \
         (comment)-[:REPLY_OF]->(message) \
         RETURN member, message",
    );
    let hops = expands(&plan.ops);
    assert_eq!(hops.len(), 3, "{:?}", plan.ops);
    let message = hops[0].1;
    // The reply hop comes first, from `comment`.
    assert_eq!(hops[0].2, crate::Direction::Out);
    assert_ne!(hops[0].0, first_scan(&plan), "{:?}", plan.ops);
    // The membership path then ends on the bound `message`.
    assert_eq!(hops[2].1, message, "{:?}", plan.ops);
}

#[test]
fn match_patterns_without_a_bound_node_keep_their_written_order() {
    let plan = bind_plan("MATCH (a:Post)-[:R]->(b), (c:Forum)-[:S]->(d) RETURN a, c");
    let hops = expands(&plan.ops);
    assert_eq!(hops.len(), 2);
    assert_eq!(hops[0].0, first_scan(&plan));
}

#[test]
fn match_patterns_keep_their_written_order_when_a_property_reads_a_variable() {
    // `{k: a.k}` reads `a`, so the pattern binding `a` must stay first.
    let plan =
        bind_plan("MATCH (f:Forum) MATCH (a:Post)-[:R]->(b), (c {k: a.k})-[:S]->(f) RETURN a, c");
    let hops = expands(&plan.ops);
    assert_eq!(hops.len(), 2);
    assert_eq!(hops[0].2, crate::Direction::Out);
    assert_ne!(hops[0].0, first_scan(&plan), "{:?}", plan.ops);
}

#[test]
fn optional_match_after_an_aggregating_with_anchors_on_the_group_key() {
    // The shape of an analytical query: the group key `forum` leaves the
    // aggregating `WITH` as a node, and the OPTIONAL MATCH reads it last.
    let plan = bind_plan(
        "MATCH (f:Person)-[:KNOWS]-(friend) \
         MATCH (friend)<-[:HAS_MEMBER]-(forum) \
         WITH forum, collect(friend) AS friends \
         OPTIONAL MATCH (friend)<-[:HAS_CREATOR]-(post)<-[:CONTAINER_OF]-(forum) \
         WHERE friend IN friends \
         WITH forum, count(post) AS postCount \
         RETURN forum, postCount",
    );
    let forum = plan
        .ops
        .iter()
        .find_map(|op| match op {
            GraphOp::Aggregate { group_vars, .. } => group_vars.first().copied().flatten(),
            _ => None,
        })
        .expect("the aggregating WITH names its group key");
    let child = plan
        .ops
        .iter()
        .find_map(|op| match op {
            GraphOp::Optional { child } => Some(child.ops.clone()),
            _ => None,
        })
        .expect("query has an OPTIONAL MATCH");
    assert!(
        matches!(child.first(), Some(GraphOp::NodeScan { var, .. }) if *var == forum),
        "{child:?}"
    );
    assert!(unanchored_scans(&child, &[forum]).is_empty(), "{child:?}");
    let hops = expands(&child);
    assert_eq!(hops.len(), 2);
    assert_eq!(hops[0].0, forum);
}

// -----------------------------------------------------------------------
// A path that closes on a second bound node (#1984)
// -----------------------------------------------------------------------

/// The relationship variable of each expansion, in plan order.
fn expand_edges(ops: &[GraphOp]) -> Vec<VarId> {
    ops.iter()
        .filter_map(|op| match op {
            GraphOp::Expand { edge, .. } => Some(*edge),
            _ => None,
        })
        .collect()
}

/// Each relationship-uniqueness check, in plan order.
fn uniqueness_checks(ops: &[GraphOp]) -> Vec<(VarId, Vec<VarId>)> {
    ops.iter()
        .filter_map(|op| match op {
            GraphOp::RelationshipUnique { edge, prior_edges } => Some((*edge, prior_edges.clone())),
            _ => None,
        })
        .collect()
}

/// The ops that lower the pattern under test: the child of the first
/// `OPTIONAL MATCH`, or the plan's own ops when the clause is a plain `MATCH`.
fn pattern_ops(plan: &GraphPlan) -> Vec<GraphOp> {
    plan.ops
        .iter()
        .find_map(|op| match op {
            GraphOp::Optional { child } => Some(child.ops.clone()),
            _ => None,
        })
        .unwrap_or_else(|| plan.ops.clone())
}

/// The variables of the leading node scans: the nodes a test's first `MATCH`
/// binds before the pattern under test.
fn leading_scans(ops: &[GraphOp], count: usize) -> Vec<VarId> {
    let scans: Vec<VarId> = ops
        .iter()
        .filter_map(|op| match op {
            GraphOp::NodeScan { var, .. } => Some(*var),
            _ => None,
        })
        .take(count)
        .collect();
    assert_eq!(scans.len(), count, "{ops:?}");
    scans
}

const CLOSING_PATTERN: &str = "(friend)<-[:HAS_CREATOR]-(post:Post)-[:HAS_TAG]->(:Tag)\
                               <-[:HAS_INTEREST]-(person)";

/// The shape this rewrite exists for, checked on the ops of either clause kind.
fn assert_closes_from_the_bound_node(ops: &[GraphOp], outer: &[VarId]) {
    let (person, friend) = (outer[0], outer[1]);
    // No hop expands into the bound `person`: every arrival at it is the
    // reversed closing hop, which leaves it.
    let hops = expands(ops);
    assert_eq!(hops.len(), 3, "{ops:?}");
    assert!(hops.iter().all(|hop| hop.1 != person), "{hops:?}");
    // friend -> post -> tag, then person -> the same tag.
    assert_eq!(hops[0].0, friend);
    assert_eq!(hops[1].0, hops[0].1, "the second hop continues the first");
    assert_eq!(hops[2].0, person, "the closing hop leaves the bound node");
    assert_eq!(
        hops[2].1, hops[1].1,
        "both halves meet on the node before the closing hop"
    );
    assert_eq!(
        hops.iter().map(|hop| hop.2).collect::<Vec<_>>(),
        vec![
            crate::Direction::In,
            crate::Direction::Out,
            crate::Direction::Out
        ],
        "the closing hop is read backwards: the tag is the target of HAS_INTEREST"
    );
    // The scan of `person` is the only scan the closing half needs and it is
    // bound by the outer query, so nothing is scanned from scratch.
    assert!(unanchored_scans(ops, outer).is_empty(), "{ops:?}");
}

#[test]
fn optional_match_closes_a_path_on_a_bound_node_from_that_node() {
    let (ops, outer) = optional_child(&format!(
        "MATCH (person:Person {{id: 1}}), (friend:Person {{id: 2}}) \
         OPTIONAL MATCH {CLOSING_PATTERN} RETURN friend, person, post"
    ));
    assert_eq!(outer.len(), 2, "{outer:?}");
    assert_closes_from_the_bound_node(&ops, &outer);
}

#[test]
fn match_closes_a_path_on_a_bound_node_from_that_node() {
    let plan = bind_plan(&format!(
        "MATCH (person:Person {{id: 1}}), (friend:Person {{id: 2}}) \
         MATCH {CLOSING_PATTERN} RETURN friend, person, post"
    ));
    let outer = leading_scans(&plan.ops, 2);
    // The two scans of the first clause are the only scans from scratch.
    assert_eq!(unanchored_scans(&plan.ops, &[]), outer, "{:?}", plan.ops);
    assert_closes_from_the_bound_node(&plan.ops, &outer);
}

#[test]
fn the_meeting_node_keeps_its_labels_and_properties() {
    let (ops, outer) = optional_child(
        "MATCH (f:Forum), (z:Tag) \
         OPTIONAL MATCH (f)-[:R]->(x)-[:Q]->(m:Mid {k: 1})-[:S]->(z) RETURN f, m, z",
    );
    assert!(unanchored_scans(&ops, &outer).is_empty(), "{ops:?}");
    let hops = expands(&ops);
    assert_eq!(hops.len(), 3, "{ops:?}");
    let meeting = hops[1].1;
    assert_eq!((hops[2].0, hops[2].1), (outer[1], meeting), "{hops:?}");
    // The first half enforces the label and the property once; the closing
    // half re-reads the meeting node bare.
    let scans = |labelled: bool| {
        ops.iter()
            .filter(|op| {
                matches!(op, GraphOp::NodeScan { var, ty }
                    if *var == meeting && ty.is_some() == labelled)
            })
            .count()
    };
    assert_eq!((scans(true), scans(false)), (1, 1), "{ops:?}");
    let filters = ops
        .iter()
        .filter(|op| matches!(op, GraphOp::Filter { .. }))
        .count();
    assert_eq!(filters, 1, "the property filter is applied once: {ops:?}");
}

#[test]
fn two_patterns_of_one_clause_close_on_distinct_anonymous_meeting_nodes() {
    // One relationship type throughout, so that every pair of relationships
    // is subject to uniqueness whatever rule decides which pairs need it.
    let (ops, outer) = optional_child(
        "MATCH (a:Forum), (b:Tag) \
         OPTIONAL MATCH (a)-[:R]->()-[:R]->()-[:R]->(b), \
                        (a)-[:R]->()-[:R]->()-[:R]->(b) RETURN a, b",
    );
    assert!(unanchored_scans(&ops, &outer).is_empty(), "{ops:?}");
    let hops = expands(&ops);
    assert_eq!(hops.len(), 6, "{ops:?}");
    assert_eq!(hops[2].1, hops[1].1);
    assert_eq!(hops[5].1, hops[4].1);
    assert_ne!(
        hops[1].1, hops[4].1,
        "the two patterns do not share their anonymous nodes"
    );
    // All six relationships stay mutually distinct across the patterns.
    let edges = expand_edges(&ops);
    let checks = uniqueness_checks(&ops);
    assert_eq!(checks.last(), Some(&(edges[5], edges[..5].to_vec())));
}

#[test]
fn relationship_uniqueness_spans_both_halves_of_a_split_path() {
    // Every relationship has the same declared type, so each pair can match
    // the same stored relationship. The closing hop is checked against both
    // relationships of the first half, not only against the one it meets.
    for (clause, query) in [
        (
            "OPTIONAL MATCH",
            "MATCH (f), (p) OPTIONAL MATCH (f)-[:E]->(m)-[:E]->(t)<-[:E]-(p) RETURN m",
        ),
        (
            "MATCH",
            "MATCH (f), (p) MATCH (f)-[:E]->(m)-[:E]->(t)<-[:E]-(p) RETURN m",
        ),
        (
            "undirected",
            "MATCH (f), (p) OPTIONAL MATCH (f)-[:E]-(m)-[:E]-(t)-[:E]-(p) RETURN m",
        ),
        (
            "untyped",
            "MATCH (f), (p) OPTIONAL MATCH (f)-[]-(m)-[]-(t)-[]-(p) RETURN m",
        ),
    ] {
        let plan = bind_plan(query);
        let ops = pattern_ops(&plan);
        let hops = expands(&ops);
        assert_eq!(hops.len(), 3, "{clause}: {ops:?}");
        // The closing hop leaves the bound node and meets the first half on
        // its last node: the plan is split, not blind.
        assert_eq!(hops[2].1, hops[1].1, "{clause}: {hops:?}");
        let edges = expand_edges(&ops);
        assert_eq!(
            uniqueness_checks(&ops),
            vec![
                (edges[1], vec![edges[0]]),
                (edges[2], vec![edges[0], edges[1]]),
            ],
            "{clause}: {ops:?}"
        );
    }
}

#[test]
fn an_anonymous_meeting_node_is_not_visible_to_return_star() {
    let plan = bind_plan(
        "MATCH (f:Forum), (z:Tag) \
         OPTIONAL MATCH (f)-[:R]->()-[:Q]->()-[:S]->(z) RETURN *",
    );
    let aliases: Vec<String> = plan
        .ops
        .iter()
        .rev()
        .find_map(|op| match op {
            GraphOp::Project { items, .. } => Some(
                items
                    .iter()
                    .filter_map(|item| item.alias.clone())
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .expect("RETURN * projects");
    let mut sorted = aliases.clone();
    sorted.sort();
    assert_eq!(sorted, ["f", "z"], "{aliases:?}");
}

#[test]
fn every_later_bound_node_closes_its_own_path() {
    let (ops, outer) = optional_child(
        "MATCH (a:Forum), (b:Tag), (c:Post) \
         OPTIONAL MATCH (a)-[:R]->(x)-[:R2]->(x2)-[:S]->(b)-[:T]->(y)-[:T2]->(y2)-[:U]->(c) \
         RETURN a, b, c, x, y",
    );
    assert!(unanchored_scans(&ops, &outer).is_empty(), "{ops:?}");
    let (a, b, c) = (outer[0], outer[1], outer[2]);
    let hops = expands(&ops);
    // a -> x -> x2, b -> x2, then b -> y -> y2, c -> y2.
    assert_eq!(hops.len(), 6, "{ops:?}");
    assert_eq!(
        hops.iter().map(|hop| hop.0).collect::<Vec<_>>(),
        [a, hops[0].1, b, b, hops[3].1, c]
    );
    assert_eq!(hops[2].1, hops[1].1, "a and b meet on x2");
    assert_eq!(hops[5].1, hops[4].1, "b and c meet on y2");
    assert_ne!(hops[1].1, hops[4].1);
}

#[test]
fn optional_match_reads_its_head_backwards_and_still_closes_on_the_last_bound_node() {
    // `a` is bound after unbound `z`, and `b` closes the rest: z <- a, a -> x
    // -> y, then b -> y.
    let (ops, outer) = optional_child(
        "MATCH (a:Forum), (b:Tag) \
         OPTIONAL MATCH (z)-[:R]->(a)-[:S]->(x)-[:T]->(y)-[:V]->(b) RETURN a, b, x, y, z",
    );
    assert!(unanchored_scans(&ops, &outer).is_empty(), "{ops:?}");
    let (a, b) = (outer[0], outer[1]);
    let hops = expands(&ops);
    assert_eq!(hops.len(), 4, "{ops:?}");
    assert_eq!(
        hops.iter().map(|hop| hop.0).collect::<Vec<_>>(),
        [a, a, hops[1].1, b]
    );
    assert_eq!(
        hops.iter().map(|hop| hop.2).collect::<Vec<_>>(),
        vec![
            crate::Direction::In,
            crate::Direction::Out,
            crate::Direction::Out,
            crate::Direction::In
        ]
    );
    assert_eq!(hops[3].1, hops[2].1, "a and b meet on y");
}

#[test]
fn bound_nodes_that_follow_each_other_directly_keep_their_order() {
    // The hop between two bound nodes already starts at a bound node, and the
    // hop after the second one continues from it.
    for query in [
        "MATCH (a:Forum), (b:Tag) OPTIONAL MATCH (a)-[:R]->(b)-[:S]->(x) RETURN a, b, x",
        "MATCH (a:Forum), (b:Tag) OPTIONAL MATCH (a)-[:R]->(b), (b)-[:S]->(x) RETURN a, b, x",
    ] {
        let (ops, outer) = optional_child(query);
        let hops = expands(&ops);
        assert_eq!(hops.len(), 2, "{query}: {ops:?}");
        assert_eq!(
            (hops[0].0, hops[0].1, hops[1].0),
            (outer[0], outer[1], outer[1]),
            "{query}: {ops:?}"
        );
    }
}

#[test]
fn a_path_that_closes_after_one_unbound_node_keeps_its_order() {
    // `person` and `liker` are bound and one message separates them. Either
    // direction of the closing hop is the better plan for some graph, and no
    // statistics are available to the binder: the diamond is lowered as
    // written, so the last hop expands from the message into the bound liker.
    for clause in ["MATCH", "OPTIONAL MATCH"] {
        let plan = bind_plan(&format!(
            "MATCH (person:Person {{id: 1}}), (liker:Person {{id: 2}}) \
             {clause} (person)<-[:HAS_CREATOR]-(message)<-[like:LIKES]-(liker) \
             WHERE like.creationDate = 7 RETURN message"
        ));
        let outer = leading_scans(&plan.ops, 2);
        let ops = pattern_ops(&plan);
        let hops = expands(&ops);
        assert_eq!(hops.len(), 2, "{clause}: {ops:?}");
        assert_eq!(hops[0].0, outer[0], "{clause}: starts at the bound person");
        assert_eq!(
            (hops[1].0, hops[1].1),
            (hops[0].1, outer[1]),
            "{clause}: the last hop expands into the bound liker"
        );
    }
}

#[test]
fn patterns_the_rewrite_cannot_reverse_still_expand_into_the_closing_node() {
    for query in [
        // A named path would list its nodes in the other order.
        "MATCH (a:Forum), (z:Tag) {m} p = (a)-[:R]->(x)-[:Q]->(y)-[:S]->(z) RETURN a",
        // A named variable-length relationship would list its edges in the
        // other order.
        "MATCH (a:Forum), (z:Tag) {m} (a)-[:R]->(x)-[:Q]->(y)-[r:S*1..2]->(z) RETURN a",
        // A property that reads another variable depends on binding order.
        "MATCH (a:Forum), (z:Tag) {m} (a)-[:R]->(x {k: a.k})-[:Q]->(y)-[:S]->(z) RETURN a",
        "MATCH (a:Forum), (z:Tag) {m} (a)-[:R]->(x)-[:Q]->(y)-[:S {k: a.k}]->(z) RETURN a",
    ] {
        for clause in ["MATCH", "OPTIONAL MATCH"] {
            let query = query.replace("{m}", clause);
            let plan = bind_plan(&query);
            let z = leading_scans(&plan.ops, 2)[1];
            let ops = pattern_ops(&plan);
            assert!(
                expands(&ops).iter().any(|hop| hop.1 == z),
                "{query} should keep expanding into the bound node: {ops:?}"
            );
        }
    }
}

#[test]
fn a_path_with_one_bound_node_at_its_start_is_unchanged() {
    for clause in ["MATCH", "OPTIONAL MATCH"] {
        let plan = bind_plan(&format!(
            "MATCH (a:Forum) {clause} (a)-[:R]->(x)-[:S]->(y) RETURN a, x, y"
        ));
        let a = leading_scans(&plan.ops, 1)[0];
        let ops = pattern_ops(&plan);
        let hops = expands(&ops);
        assert_eq!(hops.len(), 2, "{clause}: {ops:?}");
        assert_eq!((hops[0].0, hops[1].0), (a, hops[0].1), "{clause}");
    }
}

#[test]
fn a_bare_occurrence_keeps_the_label_that_resolves_a_property() {
    // `Forum` and `Message` both declare `id`, so `m.id` resolves only through
    // the label `m` carries. Whichever pattern of the clause lowers last, the
    // bare `(m)` must not erase the `Message` label of the other occurrence.
    let doc: OntologyDoc = serde_json::from_str(
        r#"{"ontology_id":"bare-occurrence","version":"1","entity_types":[{"name":"Forum"},{"name":"Message"},{"name":"Thing"}],"relation_types":[{"name":"R","src":"Message","dst":"Thing"},{"name":"S","src":"Message","dst":"Forum"}],"properties":[{"owner":"Forum","name":"id","type":"int64"},{"owner":"Message","name":"id","type":"int64"}]}"#,
    )
    .unwrap();
    let ontology = OntologyCompiler::compile(&doc).unwrap();
    let binder = Binder::new(
        Some(OntologyHandle::new(ontology)),
        Arc::new(Mutex::new(RuntimeCatalog::new())),
        OntologyMode::Strict,
    );
    for query in [
        "MATCH (f:Forum) MATCH (m)-[:R]->(x), (m:Message)-[:S]->(f) RETURN m.id",
        "MATCH (f:Forum) MATCH (m:Message)-[:S]->(f), (m)-[:R]->(x) RETURN m.id",
        "MATCH (f:Forum) MATCH (m:Message)-[:S]->(f) MATCH (m)-[:R]->(x) RETURN m.id",
    ] {
        binder
            .bind(&parse(query).unwrap())
            .unwrap_or_else(|errors| panic!("{query}: {errors:?}"));
    }
}
