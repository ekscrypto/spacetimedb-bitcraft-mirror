use super::{and_expr, equality_term, IxScanInfo, MAX_EXACT_INDEX_COLS};
use crate::plan::{IndexBranch, IndexProbe, Label, PhysicalExpr};
use spacetimedb_lib::AlgebraicValue;
use spacetimedb_primitives::ColId;
use spacetimedb_schema::schema::TableSchema;
use spacetimedb_sql_parser::ast::{BinOp, LogOp};

fn branch_key(branch: &[PhysicalExpr], label: Label, columns: &[ColId]) -> Option<AlgebraicValue> {
    let literal = |col: &ColId| {
        branch.iter().find_map(|term| {
            let PhysicalExpr::BinOp(BinOp::Eq, lhs, rhs) = term else {
                return None;
            };
            match (&**lhs, &**rhs) {
                (PhysicalExpr::Field(f), PhysicalExpr::Value(v)) if f.label == label && f.field_pos == col.idx() => {
                    Some(v.clone())
                }
                _ => None,
            }
        })
    };
    match columns {
        [col] => literal(col),
        _ => Some(AlgebraicValue::product(
            columns.iter().map(literal).collect::<Option<Vec<_>>>()?,
        )),
    }
}

/// When there is no common index, each arm needs its own indexed equality.
/// Remove only the term used for that seek. Evaluate the remaining terms
/// against rows from that arm, not against the much larger union of candidates.
pub(super) fn select_mixed(
    schema: &TableSchema,
    label: Label,
    branches: &[PhysicalExpr],
    pos: usize,
) -> Option<IxScanInfo> {
    let mut probes = Vec::with_capacity(branches.len());
    for branch in branches {
        let terms = match branch {
            PhysicalExpr::LogOp(LogOp::And, terms) => terms.as_slice(),
            term => std::slice::from_ref(term),
        };
        let (unique, term_pos, index_id, key) = terms
            .iter()
            .enumerate()
            .filter_map(|(i, term)| {
                let (col, PhysicalExpr::Value(key)) = equality_term(term, label)? else {
                    return None;
                };
                let index = schema
                    .indexes
                    .iter()
                    .find(|ix| ix.index_algorithm.columns().as_singleton() == Some(col))?;
                Some((
                    schema.is_unique(&index.index_algorithm.columns()),
                    i,
                    index.index_id,
                    key,
                ))
            })
            .max_by_key(|(unique, ..)| *unique)?;
        let mut remaining = terms.to_vec();
        remaining.remove(term_pos);
        let filter = and_expr(remaining);
        probes.push((unique, IndexBranch { index_id, key, filter }));
    }
    // A unique probe contributes at most one row to the overlap set. Stream
    // nonunique probes last so the final posting list need not be stored.
    probes.sort_by_key(|(unique, _)| !unique);
    let branches: Box<[_]> = probes.into_iter().map(|(_, probe)| probe).collect();
    Some(IxScanInfo {
        index_id: branches.first()?.index_id,
        consumed_exprs: vec![pos],
        probe: IndexProbe::Union(branches),
    })
}

/// All disjuncts must imply a complete literal key on the *same* index.
/// Distinct keys have disjoint postings; repeated keys are visited only once.
pub(super) fn select(schema: &TableSchema, label: Label, branches: &[PhysicalExpr], pos: usize) -> Option<IxScanInfo> {
    if !branches.iter().any(|b| matches!(b, PhysicalExpr::LogOp(LogOp::And, _))) {
        return None;
    }
    let terms: Vec<_> = branches
        .iter()
        .map(|branch| match branch {
            PhysicalExpr::LogOp(LogOp::And, terms) => terms.as_slice(),
            term => std::slice::from_ref(term),
        })
        .collect();
    let mut best = None;
    let mut best_rank = (false, 0);
    for index in &schema.indexes {
        let cols = index.index_algorithm.columns();
        let rank = (schema.is_unique(&cols), cols.len());
        let cols: Vec<_> = cols.iter().collect();
        if cols.is_empty() || cols.len() > MAX_EXACT_INDEX_COLS || rank <= best_rank {
            continue;
        }
        let Some(mut keys) = terms
            .iter()
            .map(|b| branch_key(b, label, &cols))
            .collect::<Option<Vec<_>>>()
        else {
            continue;
        };
        // With any extra condition the probes are only a necessary condition:
        // keep the OR intact so residuals stay paired with their own keys.
        let exact = terms.iter().all(|branch| branch.len() == cols.len());
        keys.sort_unstable();
        keys.dedup();
        best_rank = rank;
        best = Some(IxScanInfo {
            index_id: index.index_id,
            consumed_exprs: if exact { vec![pos] } else { vec![] },
            probe: if keys.len() == 1 {
                IndexProbe::Point(PhysicalExpr::Value(keys.pop().unwrap()))
            } else {
                IndexProbe::Points(keys.into_boxed_slice())
            },
        });
    }
    best
}
