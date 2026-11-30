use anyhow::{bail, Result};
use derive_more::From;
use either::Either;
use spacetimedb_data_structures::map::HashSet;
use spacetimedb_expr::{
    expr::{AggType, CollectViews},
    StatementSource,
};
use spacetimedb_lib::{query::Delta, sats::size_of::SizeOf, AlgebraicType, AlgebraicValue, ProductValue};
use spacetimedb_primitives::{ColId, ColOrCols, ColSet, IndexId, TableId, ViewId};
use spacetimedb_schema::schema::{IndexSchema, TableSchema, VIEW_ARG_HASH_COL};
use spacetimedb_sql_parser::ast::{BinOp, LogOp};
use spacetimedb_table::table::RowRef;
use std::{
    borrow::Cow,
    ops::{Bound, Deref, DerefMut},
    sync::Arc,
};

use crate::rules::{
    ComputePositions, HashToIxJoin, IxScanFromPredicates, PushConstAnd, PushConstEq, PushLimit, ReorderDeltaJoinRhs,
    ReorderHashJoin, RewriteRule, UniqueHashJoinRule, UniqueIxJoinRule,
};

/// Table aliases are replaced with labels in the physical plan
#[derive(Debug, Clone, Copy, PartialEq, Eq, From)]
pub struct Label(pub usize);

/// Resolves formal parameters during expression evaluation.
///
/// Physical plans store parameter slots.
/// Concrete variable bindings are supplied at runtime
/// and implement this minimal interface.
pub trait ParamResolver {
    fn resolve_param(&self, param: ParamSlot, ty: &AlgebraicType) -> AlgebraicValue;
}

/// A runtime parameter slot in a physical plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParamSlot(pub u16);

pub const PARAM_SENDER: ParamSlot = ParamSlot(0);
pub const PARAM_VIEW_ARG_HASH_EMPTY: ParamSlot = ParamSlot(1);
pub const PARAM_VIEW_ARG_HASH_SENDER: ParamSlot = ParamSlot(2);

/// Physical plans always terminate with a projection.
/// This type of projection returns row ids.
///
/// It can represent:
///
/// ```sql
/// select * from t
/// ```
///
/// and
///
/// ```sql
/// select t.* from t join ...
/// ```
///
/// but not
///
/// ```sql
/// select a from t
/// ```
#[derive(Debug, Clone)]
pub enum ProjectPlan {
    None(PhysicalPlan),
    Name(PhysicalPlan, Label, Option<usize>),
}

impl Deref for ProjectPlan {
    type Target = PhysicalPlan;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::None(plan) | Self::Name(plan, ..) => plan,
        }
    }
}

impl DerefMut for ProjectPlan {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::None(plan) | Self::Name(plan, ..) => plan,
        }
    }
}

impl CollectViews for ProjectPlan {
    fn collect_views(&self, views: &mut HashSet<ViewId>) {
        match self {
            Self::None(plan) | Self::Name(plan, ..) => plan.collect_views(views),
        }
    }
}

impl ProjectPlan {
    pub fn optimize(self) -> Result<Self> {
        self.optimize_with_row_counts(&|_| None)
    }

    /// Optimize using optional table cardinalities from the current transaction.
    pub fn optimize_with_row_counts(self, row_count: &impl Fn(TableId) -> Option<u64>) -> Result<Self> {
        match self {
            Self::None(plan) => Ok(Self::None(plan.optimize_with_row_counts(vec![], row_count)?)),
            Self::Name(plan, label, _) => {
                let plan = plan.optimize_with_row_counts(vec![label], row_count)?;
                let n = plan.nfields();
                let pos = plan.position(&label);
                Ok(match n {
                    1 => Self::None(plan),
                    _ => Self::Name(plan, label, pos),
                })
            }
        }
    }

    /// Unwrap the underlying physical plan
    pub fn physical_plan(&self) -> &PhysicalPlan {
        match self {
            Self::None(plan) | Self::Name(plan, ..) => plan,
        }
    }

    /// Does this plan select or return whole (unprojected) rows from a single table?
    pub fn return_table(&self) -> Option<Arc<TableSchema>> {
        match self {
            Self::None(plan) => plan.return_table(),
            Self::Name(plan, label, _) => plan.find_table_schema(label),
        }
    }

    /// Does this plan select or return whole (unprojected) rows from a view?
    pub fn returns_view_table(&self) -> bool {
        self.return_table().is_some_and(|schema| schema.is_view())
    }

    /// Does this plan read from an (anonymous) view?
    pub fn reads_from_view(&self, anonymous: bool) -> bool {
        match self {
            Self::None(plan) | Self::Name(plan, ..) => plan.reads_from_view(anonymous),
        }
    }

    /// Does this plan use an event table as the lookup (rhs) table in a semi-join?
    pub fn reads_from_event_table(&self) -> bool {
        match self {
            Self::None(plan) | Self::Name(plan, ..) => plan.reads_from_event_table(),
        }
    }
}

/// Physical plans always terminate with a projection.
/// This type can project fields within a table.
///
/// That is, it can represent:
///
/// ```sql
/// select a from t
/// ```
///
/// as well as
///
/// ```sql
/// select t.a, s.b from t join s ...
/// ```
///
/// TODO: LIMIT and COUNT were added rather hastily.
/// We should rethink having separate plan types for projections and selections,
/// as it makes optimization more difficult the more they diverge.
///
/// Note that RLS takes a single expression and produces a list of expressions.
/// Hence why these variants take lists rather than single expressions.
/// See [spacetimedb_expr::ProjectList] for details.
#[derive(Debug)]
pub enum ProjectListPlan {
    /// A plan that returns physical rows
    Name(Vec<ProjectPlan>),
    /// A plan that returns virtual rows
    List(Vec<PhysicalPlan>, Vec<TupleField>),
    /// A plan that limits rows
    Limit(Box<ProjectListPlan>, u64),
    /// An aggregate function
    Agg(Vec<PhysicalPlan>, AggType),
}

impl ProjectListPlan {
    pub fn optimize(self) -> Result<Self> {
        self.optimize_with_row_counts(&|_| None)
    }

    /// Optimize using optional table cardinalities from the current transaction.
    pub fn optimize_with_row_counts(self, row_count: &impl Fn(TableId) -> Option<u64>) -> Result<Self> {
        match self {
            Self::Name(plan) => Ok(Self::Name(
                plan.into_iter()
                    .map(|plan| plan.optimize_with_row_counts(row_count))
                    .collect::<Result<_>>()?,
            )),
            Self::Limit(plan, n) => {
                let mut limit = Self::Limit(Box::new(plan.optimize_with_row_counts(row_count)?), n);
                // Merge a limit with a scan if possible
                if PushLimit::matches(&limit).is_some() {
                    limit = PushLimit::rewrite(limit, ())?;
                }
                Ok(limit)
            }
            Self::Agg(plan, agg_type) => Ok(Self::Agg(
                plan.into_iter()
                    .map(|plan| plan.optimize_with_row_counts(vec![], row_count))
                    .collect::<Result<_>>()?,
                agg_type,
            )),
            Self::List(plans, mut fields) => {
                let mut optimized_plans = Vec::with_capacity(plans.len());
                for plan in plans {
                    // Collect the names of the relvars
                    let labels = fields.iter().map(|field| field.label).collect();
                    // Optimize each plan
                    let optimized_plan = plan.optimize_with_row_counts(labels, row_count)?;
                    // Compute the position of each relvar referenced in the projection
                    for TupleField { label, label_pos, .. } in &mut fields {
                        *label_pos = optimized_plan.position(label);
                    }
                    optimized_plans.push(optimized_plan);
                }
                Ok(Self::List(optimized_plans, fields))
            }
        }
    }

    /// Returns an iterator over the underlying physical plans
    pub fn plan_iter(&self) -> impl Iterator<Item = &PhysicalPlan> + '_ {
        match self {
            Self::List(plans, _) | Self::Agg(plans, _) => Either::Left(plans.iter()),
            Self::Name(plans) => Either::Right(plans.iter().map(|plan| plan.physical_plan())),
            Self::Limit(plan, _) => plan.plan_iter(),
        }
    }

    /// Does this plan select or return whole (unprojected) rows from a single table?
    pub fn return_table(&self) -> Option<Arc<TableSchema>> {
        match self {
            Self::Name(plans) => plans.first().and_then(ProjectPlan::return_table),
            Self::Limit(plan, _) => plan.return_table(),
            Self::List(..) | Self::Agg(..) => None,
        }
    }

    /// Does this plan select or return whole (unprojected) rows from a view?
    pub fn returns_view_table(&self) -> bool {
        self.return_table().is_some_and(|schema| schema.is_view())
    }

    /// Does this plan read from an (anonymous) view?
    pub fn reads_from_view(&self, anonymous: bool) -> bool {
        match self {
            Self::Limit(plan, _) => plan.reads_from_view(anonymous),
            Self::Name(plans) => plans.iter().any(|plan| plan.reads_from_view(anonymous)),
            Self::List(plans, ..) | Self::Agg(plans, ..) => plans.iter().any(|plan| plan.reads_from_view(anonymous)),
        }
    }

    /// Does this plan use an event table as the lookup (rhs) table in a semi-join?
    pub fn reads_from_event_table(&self) -> bool {
        match self {
            Self::Limit(plan, _) => plan.reads_from_event_table(),
            Self::Name(plans) => plans.iter().any(|plan| plan.reads_from_event_table()),
            Self::List(plans, ..) | Self::Agg(plans, ..) => plans.iter().any(|plan| plan.reads_from_event_table()),
        }
    }
}

/// Query operators return tuples of rows.
/// And this type refers to a field of a row within a tuple.
///
/// Note that from the perspective of the optimizer,
/// tuple elements have names or labels,
/// so as to preserve query semantics across rewrites.
///
/// However from the perspective of the query engine,
/// tuple elements are entirely positional.
/// Hence the need for both `label` and `label_pos`.
///
/// The former is consistent across rewrites.
/// The latter is only computed once after optimization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TupleField {
    pub label: Label,
    pub label_pos: Option<usize>,
    pub field_pos: usize,
}

/// A physical plan represents a concrete evaluation strategy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PhysicalPlan {
    /// Scan a table row by row, returning row ids
    TableScan(TableScan, Label),
    /// Fetch row ids from an index
    IxScan(IxScan, Label),
    /// An index join + projection
    IxJoin(IxJoin, Semi),
    /// A hash join + projection
    HashJoin(HashJoin, Semi),
    /// A nested loop join
    NLJoin(Box<PhysicalPlan>, Box<PhysicalPlan>),
    /// A tuple-at-a-time filter
    Filter(Box<PhysicalPlan>, PhysicalExpr),
}

impl CollectViews for PhysicalPlan {
    fn collect_views(&self, views: &mut HashSet<ViewId>) {
        self.visit(&mut |plan| {
            let view_info = match plan {
                Self::TableScan(scan, _) => &scan.schema.view_info,
                Self::IxScan(scan, _) => &scan.schema.view_info,
                Self::IxJoin(join, _) => &join.rhs.view_info,
                _ => return,
            };
            if let Some(info) = view_info {
                views.insert(info.view_id);
            }
        });
    }
}

impl PhysicalPlan {
    /// Walks the plan tree and calls `f` on every op
    pub fn visit(&self, f: &mut impl FnMut(&Self)) {
        f(self);
        match self {
            Self::IxJoin(IxJoin { lhs: input, .. }, _) | Self::Filter(input, _) => {
                input.visit(f);
            }
            Self::NLJoin(lhs, rhs) | Self::HashJoin(HashJoin { lhs, rhs, .. }, _) => {
                lhs.visit(f);
                rhs.visit(f);
            }
            Self::TableScan(..) | Self::IxScan(..) => {}
        }
    }

    /// Walks the plan tree and calls `f` on every op
    pub fn visit_mut(&mut self, f: &mut impl FnMut(&mut Self)) {
        f(self);
        match self {
            Self::IxJoin(IxJoin { lhs: input, .. }, _) | Self::Filter(input, _) => {
                input.visit_mut(f);
            }
            Self::NLJoin(lhs, rhs) | Self::HashJoin(HashJoin { lhs, rhs, .. }, _) => {
                lhs.visit_mut(f);
                rhs.visit_mut(f);
            }
            Self::TableScan(..) | Self::IxScan(..) => {}
        }
    }

    /// Is there any subplan where `f` returns true?
    pub fn any(&self, f: &impl Fn(&Self) -> bool) -> bool {
        let mut ok = false;
        self.visit(&mut |plan| {
            ok = ok || f(plan);
        });
        ok
    }

    /// Applies `f` recursively to all subplans
    pub fn map(self, f: &impl Fn(Self) -> Self) -> Self {
        match f(self) {
            Self::Filter(input, expr) => Self::Filter(Box::new(input.map(f)), expr),
            Self::NLJoin(lhs, rhs) => Self::NLJoin(Box::new(lhs.map(f)), Box::new(rhs.map(f))),
            Self::HashJoin(join, semi) => Self::HashJoin(
                HashJoin {
                    lhs: Box::new(join.lhs.map(f)),
                    rhs: Box::new(join.rhs.map(f)),
                    ..join
                },
                semi,
            ),
            Self::IxJoin(join, semi) => Self::IxJoin(
                IxJoin {
                    lhs: Box::new(join.lhs.map(f)),
                    ..join
                },
                semi,
            ),
            plan @ Self::TableScan(..) | plan @ Self::IxScan(..) => plan,
        }
    }

    /// Applies `f` to a subplan if `ok` returns a match.
    /// Recurses until an `ok` match is found.
    pub fn map_if<Info>(
        self,
        f: impl FnOnce(Self, Info) -> Result<Self>,
        ok: impl Fn(&Self) -> Option<Info>,
    ) -> Result<Self> {
        if let Some(info) = ok(&self) {
            return f(self, info);
        }
        let matches = |plan: &PhysicalPlan| {
            // Does `ok` match a subplan?
            plan.any(&|plan| ok(plan).is_some())
        };
        Ok(match self {
            Self::TableScan(..) | Self::IxScan(..) => self,
            Self::NLJoin(lhs, rhs) => {
                if matches(&lhs) {
                    return Ok(Self::NLJoin(Box::new(lhs.map_if(f, ok)?), rhs));
                }
                if matches(&rhs) {
                    return Ok(Self::NLJoin(lhs, Box::new(rhs.map_if(f, ok)?)));
                }
                Self::NLJoin(lhs, rhs)
            }
            Self::HashJoin(join, semi) => {
                if matches(&join.lhs) {
                    return Ok(Self::HashJoin(
                        HashJoin {
                            lhs: Box::new(join.lhs.map_if(f, ok)?),
                            ..join
                        },
                        semi,
                    ));
                }
                if matches(&join.rhs) {
                    return Ok(Self::HashJoin(
                        HashJoin {
                            rhs: Box::new(join.rhs.map_if(f, ok)?),
                            ..join
                        },
                        semi,
                    ));
                }
                Self::HashJoin(join, semi)
            }
            Self::IxJoin(join, semi) => {
                if matches(&join.lhs) {
                    return Ok(Self::IxJoin(
                        IxJoin {
                            lhs: Box::new(join.lhs.map_if(f, ok)?),
                            ..join
                        },
                        semi,
                    ));
                }
                Self::IxJoin(join, semi)
            }
            Self::Filter(input, expr) => {
                if matches(&input) {
                    return Ok(Self::Filter(Box::new(input.map_if(f, ok)?), expr));
                }
                Self::Filter(input, expr)
            }
        })
    }

    /// Applies a rewrite rule once to this plan.
    /// Updates indicator variable if plan was modified.
    pub fn apply_once<R: RewriteRule<Plan = PhysicalPlan>>(self, ok: &mut bool) -> Result<Self> {
        if let Some(info) = R::matches(&self) {
            *ok = true;
            return R::rewrite(self, info);
        }
        Ok(self)
    }

    /// Recursively apply a rule to all subplans until a fixedpoint is reached.
    pub fn apply_rec<R: RewriteRule<Plan = PhysicalPlan>>(self) -> Result<Self> {
        let mut ok = false;
        let plan = self.map_if(
            |plan, info| {
                ok = true;
                R::rewrite(plan, info)
            },
            R::matches,
        )?;
        if ok {
            return plan.apply_rec::<R>();
        }
        Ok(plan)
    }

    /// Repeatedly apply a rule until a fixedpoint is reached.
    /// It does not apply rule recursively to subplans.
    pub fn apply_until<R: RewriteRule<Plan = PhysicalPlan>>(self) -> Result<Self> {
        let mut ok = false;
        let plan = self.apply_once::<R>(&mut ok)?;
        if ok {
            return plan.apply_until::<R>();
        }
        Ok(plan)
    }

    /// Optimize a plan using the following rewrites:
    ///
    /// 1. Canonicalize the plan
    /// 2. Push filters to the leaves
    /// 3. Turn filters into index scans if possible
    /// 4. Determine index and semijoins
    /// 5. Compute positions for tuple labels
    pub fn optimize(self, reqs: Vec<Label>) -> Result<Self> {
        self.optimize_with_row_counts(reqs, &|_| None)
    }

    /// Use row counts only for an unfiltered two-table, one-to-one indexed join.
    /// Other plans retain the existing heuristics, especially delta joins.
    pub fn optimize_with_row_counts(
        self,
        reqs: Vec<Label>,
        row_count: &impl Fn(TableId) -> Option<u64>,
    ) -> Result<Self> {
        let optimized = self
            .expand_views()
            .map(&Self::canonicalize)
            .reorder_unique_join(row_count)?
            .apply_rec::<PushConstAnd>()?
            .apply_rec::<PushConstEq>()?
            .apply_rec::<ReorderDeltaJoinRhs>()?
            .apply_rec::<ReorderHashJoin>()?
            .apply_rec::<HashToIxJoin>()?
            .apply_rec::<IxScanFromPredicates>()?
            .apply_rec::<UniqueIxJoinRule>()?
            .apply_rec::<UniqueHashJoinRule>()?
            .map(&crate::rules::select_prefix_scan)
            .introduce_semijoins(reqs)
            .apply_rec::<ComputePositions>()?;

        let mut unresolved_name = false;

        // Check that we've derived positional values for all named arguments
        optimized.visit(&mut |plan| {
            match plan {
                Self::Filter(_, expr) => {
                    expr.visit(&mut |expr| {
                        if let PhysicalExpr::Field(TupleField { label_pos: None, .. }) = expr {
                            unresolved_name = true;
                        }
                    });
                }
                Self::IxJoin(IxJoin { probe, .. }, _) => {
                    probe.visit(&mut |expr| {
                        if let PhysicalExpr::Field(TupleField { label_pos: None, .. }) = expr {
                            unresolved_name = true;
                        }
                    });
                }
                Self::HashJoin(
                    HashJoin {
                        lhs_field: TupleField { label_pos: None, .. },
                        ..
                    },
                    _,
                )
                | Self::HashJoin(
                    HashJoin {
                        rhs_field: TupleField { label_pos: None, .. },
                        ..
                    },
                    _,
                ) => {
                    unresolved_name = true;
                }
                _ => {}
            };
        });

        if unresolved_name {
            bail!("Could not compute positional arguments during query planning")
        }

        Ok(optimized)
    }

    /// Reorder only the root join; do not change joins inside complex queries.
    fn reorder_unique_join(self, row_count: &impl Fn(TableId) -> Option<u64>) -> Result<Self> {
        if let Self::HashJoin(join, Semi::All) = &self
            && let (Self::TableScan(lhs, lhs_label), Self::TableScan(rhs, rhs_label)) = (&*join.lhs, &*join.rhs)
            && lhs.delta.is_none()
            && rhs.delta.is_none()
            && lhs.limit.is_none()
            && rhs.limit.is_none()
            && !lhs.schema.is_event
            && !rhs.schema.is_event
            && !lhs.schema.is_view()
            && !rhs.schema.is_view()
            && join.lhs_field.label == *lhs_label
            && join.rhs_field.label == *rhs_label
        {
            let indexed_unique = |scan: &TableScan, field: &TupleField| {
                let col = ColId(field.field_pos as u16);
                scan.schema.is_unique(&spacetimedb_primitives::ColList::new(col))
                    && scan
                        .schema
                        .indexes
                        .iter()
                        .any(|index| index.index_algorithm.columns().as_singleton() == Some(col))
            };
            if indexed_unique(lhs, &join.lhs_field)
                && indexed_unique(rhs, &join.rhs_field)
                && let (Some(left), Some(right)) = (row_count(lhs.schema.table_id), row_count(rhs.schema.table_id))
                && right < left
            {
                return ReorderHashJoin::rewrite(self, ());
            }
        }
        Ok(self)
    }

    /// If a view has private arguments, its backing table has an `arg_hash` column.
    /// This column tracks which rows belong to which argument tuple.
    ///
    /// As a result, queries over views cannot read the entire backing table.
    /// They must only select the rows corresponding to the view arguments used
    /// by each view reference. Hence we must add an implicit selection over
    /// these types of views.
    ///
    /// Ex.
    /// ```sql
    /// SELECT * FROM my_view
    /// ```
    ///
    /// becomes the equivalent of
    /// ```sql
    /// SELECT * FROM my_view WHERE arg_hash = <current view arg hash>
    /// ```
    fn expand_views(self) -> Self {
        match self {
            Self::TableScan(scan, label) if scan.schema.is_view() => {
                let param = if scan.schema.is_anonymous_view() {
                    PARAM_VIEW_ARG_HASH_EMPTY
                } else {
                    PARAM_VIEW_ARG_HASH_SENDER
                };
                let arg_hash = PhysicalExpr::Param(param, AlgebraicType::U256);
                Self::Filter(
                    Box::new(Self::TableScan(scan, label)),
                    PhysicalExpr::BinOp(
                        BinOp::Eq,
                        Box::new(arg_hash),
                        Box::new(PhysicalExpr::Field(TupleField {
                            label,
                            label_pos: None,
                            field_pos: VIEW_ARG_HASH_COL.idx(),
                        })),
                    ),
                )
            }
            Self::IxJoin(
                IxJoin {
                    lhs,
                    rhs,
                    rhs_label,
                    rhs_index,
                    unique,
                    probe,
                    rhs_delta,
                },
                semi,
            ) => Self::IxJoin(
                IxJoin {
                    lhs: Box::new(lhs.expand_views()),
                    rhs,
                    rhs_label,
                    rhs_index,
                    unique,
                    probe,
                    rhs_delta,
                },
                semi,
            ),
            Self::HashJoin(
                HashJoin {
                    lhs,
                    rhs,
                    lhs_field,
                    rhs_field,
                    unique,
                },
                semi,
            ) => Self::HashJoin(
                HashJoin {
                    lhs: Box::new(lhs.expand_views()),
                    rhs: Box::new(rhs.expand_views()),
                    lhs_field,
                    rhs_field,
                    unique,
                },
                semi,
            ),
            Self::Filter(input, expr) => Self::Filter(Box::new(input.expand_views()), expr),
            Self::NLJoin(lhs, rhs) => Self::NLJoin(Box::new(lhs.expand_views()), Box::new(rhs.expand_views())),
            Self::TableScan(..) | Self::IxScan(..) => self,
        }
    }

    /// The rewriter assumes a canonicalized plan.
    /// And this means:
    ///
    /// 1. Literals are always on the rhs of a sargable predicate.
    /// 2. Nested ANDs and ORs are flattened.
    /// 3. The lhs(rhs) expr corresponds to the lhs(rhs) of an equijoin.
    ///
    /// Examples:
    ///
    /// 1. Move values to rhs
    /// ```sql
    /// select * from a where 3 = a.x
    /// ```
    ///
    /// ... to ..
    ///
    /// ```sql
    /// select * from a where a.x = 3
    /// ```
    ///
    /// 2. Flatten ANDs and ORs
    /// ```sql
    /// select * from a where (a.x = 3 and a.y = 4) and a.z = 5
    /// ```
    ///
    /// ... to ..
    ///
    /// ```sql
    /// select * from a where a.x = 3 and a.y = 4 and a.z = 5
    /// ```
    ///
    /// 3. Canonicalize equijoin
    /// ```sql
    /// select a.* from a join b on b.id = a.id
    /// ```
    ///
    /// ... to ...
    ///
    /// ```sql
    /// select a.* from a join b on a.id = b.id
    /// ```
    fn canonicalize(self) -> Self {
        match self {
            Self::HashJoin(
                HashJoin {
                    lhs,
                    rhs,
                    lhs_field,
                    rhs_field,
                    unique,
                },
                semi,
            ) if rhs.has_label(&lhs_field.label) || lhs.has_label(&rhs_field.label) => Self::HashJoin(
                HashJoin {
                    lhs,
                    rhs,
                    lhs_field: rhs_field,
                    rhs_field: lhs_field,
                    unique,
                },
                semi,
            ),
            Self::Filter(input, expr) => {
                let move_value_to_rhs = |expr| match expr {
                    PhysicalExpr::BinOp(op, value, expr)
                        if matches!(&*value, PhysicalExpr::Value(_) | PhysicalExpr::Param(..))
                            && matches!(&*expr, PhysicalExpr::Field(..)) =>
                    {
                        match op {
                            BinOp::Eq => PhysicalExpr::BinOp(BinOp::Eq, expr, value),
                            BinOp::Ne => PhysicalExpr::BinOp(BinOp::Ne, expr, value),
                            BinOp::Lt => PhysicalExpr::BinOp(BinOp::Gt, expr, value),
                            BinOp::Gt => PhysicalExpr::BinOp(BinOp::Lt, expr, value),
                            BinOp::Lte => PhysicalExpr::BinOp(BinOp::Gte, expr, value),
                            BinOp::Gte => PhysicalExpr::BinOp(BinOp::Lte, expr, value),
                        }
                    }
                    _ => expr,
                };
                // Flatten ANDs and ORs, and move values to rhs
                Self::Filter(input, expr.flatten().map(&move_value_to_rhs))
            }
            _ => self,
        }
    }

    /// Introduce semijoins in the plan.
    ///
    /// Example:
    ///
    /// p:  project
    /// x:  join
    /// sx: semijoin
    ///
    /// ```text
    ///    p(c)
    ///     |
    ///     x
    ///    / \
    ///   x   c
    ///  / \
    /// a   b
    ///
    /// ... to ...
    ///
    ///    p(c)
    ///     |
    ///     x
    ///    / \
    ///  p(b) c
    ///   |
    ///   x
    ///  / \
    /// a   b
    ///
    /// ... to ..
    ///
    ///     sx
    ///    /  \
    ///   sx   c
    ///  /  \
    /// a    b
    /// ```
    ///
    /// ```sql
    /// select c.*
    /// from (select * from a where a.x = 3) a
    /// join b on a.id = b.id
    /// join c on b.id = c.id
    /// ```
    ///
    /// ... to ...
    ///
    /// ```sql
    /// select c.*
    /// from (
    ///   select b.*
    ///   from (select * from a where a.x = 3) a
    ///   join b on a.id = b.id
    /// ) b
    /// join c on b.id = c.id
    /// ```
    fn introduce_semijoins(self, mut reqs: Vec<Label>) -> Self {
        let append_required_label = |plan: &PhysicalPlan, reqs: &mut Vec<Label>, label: Label| {
            if !reqs.contains(&label) && plan.has_label(&label) {
                reqs.push(label);
            }
        };
        let append_probe_required_labels = |plan: &PhysicalPlan, reqs: &mut Vec<Label>, probe: &PhysicalExpr| {
            probe.visit(&mut |expr| {
                if let PhysicalExpr::Field(TupleField { label, .. }) = expr {
                    append_required_label(plan, reqs, *label);
                }
            });
        };
        match self {
            Self::Filter(input, expr) => {
                expr.visit(&mut |expr| {
                    if let PhysicalExpr::Field(TupleField { label: var, .. }) = expr
                        && !reqs.contains(var)
                    {
                        reqs.push(*var);
                    }
                });
                Self::Filter(Box::new(input.introduce_semijoins(reqs)), expr)
            }
            Self::NLJoin(lhs, rhs) => {
                let mut lhs_reqs = vec![];
                let mut rhs_reqs = vec![];

                for var in reqs {
                    append_required_label(&lhs, &mut lhs_reqs, var);
                    append_required_label(&rhs, &mut rhs_reqs, var);
                }
                let lhs = lhs.introduce_semijoins(lhs_reqs);
                let rhs = rhs.introduce_semijoins(rhs_reqs);
                let lhs = Box::new(lhs);
                let rhs = Box::new(rhs);
                Self::NLJoin(lhs, rhs)
            }
            Self::HashJoin(
                HashJoin {
                    lhs,
                    rhs,
                    lhs_field: lhs_field @ TupleField { label: u, .. },
                    rhs_field: rhs_field @ TupleField { label: v, .. },
                    unique,
                },
                Semi::All,
            ) => {
                let semi = reqs
                    .iter()
                    .all(|label| lhs.has_label(label))
                    .then_some(Semi::Lhs)
                    .or_else(|| reqs.iter().all(|label| rhs.has_label(label)).then_some(Semi::Rhs))
                    .unwrap_or(Semi::All);
                let mut lhs_reqs = vec![u];
                let mut rhs_reqs = vec![v];
                for var in reqs {
                    append_required_label(&lhs, &mut lhs_reqs, var);
                    append_required_label(&rhs, &mut rhs_reqs, var);
                }
                let lhs = lhs.introduce_semijoins(lhs_reqs);
                let rhs = rhs.introduce_semijoins(rhs_reqs);
                let lhs = Box::new(lhs);
                let rhs = Box::new(rhs);
                Self::HashJoin(
                    HashJoin {
                        lhs,
                        rhs,
                        lhs_field,
                        rhs_field,
                        unique,
                    },
                    semi,
                )
            }
            Self::IxJoin(join, Semi::All) if reqs.len() == 1 && join.rhs_label == reqs[0] => {
                let mut lhs_reqs = vec![];
                append_probe_required_labels(&join.lhs, &mut lhs_reqs, &join.probe);
                let lhs = join.lhs.introduce_semijoins(lhs_reqs);
                let lhs = Box::new(lhs);
                Self::IxJoin(IxJoin { lhs, ..join }, Semi::Rhs)
            }
            Self::IxJoin(join, Semi::All) if reqs.iter().all(|var| *var != join.rhs_label) => {
                append_probe_required_labels(&join.lhs, &mut reqs, &join.probe);
                let lhs = join.lhs.introduce_semijoins(reqs);
                let lhs = Box::new(lhs);
                Self::IxJoin(IxJoin { lhs, ..join }, Semi::Lhs)
            }
            Self::IxJoin(join, Semi::All) => {
                let mut reqs: Vec<_> = reqs.into_iter().filter(|label| label != &join.rhs_label).collect();
                append_probe_required_labels(&join.lhs, &mut reqs, &join.probe);
                let lhs = join.lhs.introduce_semijoins(reqs);
                let lhs = Box::new(lhs);
                Self::IxJoin(IxJoin { lhs, ..join }, Semi::All)
            }
            _ => self,
        }
    }

    // Does this plan return distinct values for these columns?
    pub(crate) fn returns_distinct_values(&self, label: &Label, cols: &ColSet) -> bool {
        match self {
            // Is there a unique constraint for these cols?
            Self::TableScan(TableScan { schema, .. }, var) => var == label && schema.as_ref().is_unique(&**cols),
            // Is there a unique constraint for these cols + the index cols?
            Self::IxScan(scan, var) if var == label && matches!(&scan.probe, IndexProbe::Point(_)) => {
                var == label
                    && scan
                        .schema
                        .as_ref()
                        .is_unique(&*ColSet::from_iter(cols.iter().chain(scan.index_cols().iter())))
            }
            // If the table in question is on the lhs,
            // and if the lhs returns distinct values,
            // we need the rhs to return at most one row when probed.
            // But this is a unique index join,
            // so by definition this requirement is satisfied.
            Self::IxJoin(IxJoin { lhs, unique: true, .. }, _) if lhs.has_label(label) => {
                lhs.returns_distinct_values(label, cols)
            }
            // If the table in question is on the rhs,
            // and if the rhs returns distinct values,
            // we must not probe the rhs for the same value more than once.
            // Hence the lhs must be distinct w.r.t the probe field.
            Self::IxJoin(join @ IxJoin { lhs, rhs, .. }, _) => {
                join.single_probe_field().is_some_and(|(_, lhs_field)| {
                    lhs.returns_distinct_values(&lhs_field.label, &ColSet::from(ColId(lhs_field.field_pos as u16)))
                        && rhs.as_ref().is_unique(&**cols)
                })
            }
            // If the table in question is on the lhs,
            // and if the lhs returns distinct values,
            // we need the rhs to return at most one row when probed.
            // Hence the rhs must be distinct w.r.t the probe field.
            Self::HashJoin(
                HashJoin {
                    lhs,
                    rhs,
                    rhs_field:
                        TupleField {
                            label: rhs_label,
                            field_pos: rhs_field_pos,
                            ..
                        },
                    ..
                },
                _,
            ) if lhs.has_label(label) => {
                lhs.returns_distinct_values(label, cols)
                    && rhs.returns_distinct_values(rhs_label, &ColSet::from(ColId(*rhs_field_pos as u16)))
            }
            // If the table in question is on the rhs,
            // and if the rhs returns distinct values,
            // we must not probe the rhs for the same value more than once.
            // Hence the lhs must be distinct w.r.t the probe field.
            Self::HashJoin(
                HashJoin {
                    lhs,
                    rhs,
                    lhs_field:
                        TupleField {
                            label: lhs_label,
                            field_pos: lhs_field_pos,
                            ..
                        },
                    ..
                },
                _,
            ) => {
                rhs.returns_distinct_values(label, cols)
                    && lhs.returns_distinct_values(lhs_label, &ColSet::from(ColId(*lhs_field_pos as u16)))
            }
            // For the columns in question,
            // the base table may not return distinct values,
            // but given the necessary equality conditions,
            // the filter can return distinct values for them.
            Self::Filter(input, expr) => {
                let mut cols: Vec<_> = cols.iter().collect();
                expr.visit(&mut |plan| {
                    if let PhysicalExpr::BinOp(BinOp::Eq, expr, value) = plan
                        && let (PhysicalExpr::Field(proj), PhysicalExpr::Value(..) | PhysicalExpr::Param(..)) =
                            (&**expr, &**value)
                        && proj.label == *label
                    {
                        cols.push(proj.field_pos.into());
                    }
                });
                input.returns_distinct_values(label, &ColSet::from_iter(cols))
            }
            _ => false,
        }
    }

    pub fn index_on_field(&self, label: &Label, field: usize) -> bool {
        self.any(&|plan| match plan {
            Self::TableScan(TableScan { schema, .. }, alias)
            | Self::IxScan(IxScan { schema, .. }, alias)
            | Self::IxJoin(
                IxJoin {
                    rhs: schema,
                    rhs_label: alias,
                    ..
                },
                _,
            ) if alias == label => schema.indexes.iter().any(|IndexSchema { index_algorithm, .. }| {
                index_algorithm
                    .columns()
                    .as_singleton()
                    .is_some_and(|col_id| col_id.idx() == field)
            }),
            _ => false,
        })
    }

    /// Does this plan introduce this label?
    fn has_label(&self, label: &Label) -> bool {
        self.any(&|plan| match plan {
            Self::TableScan(_, var) | Self::IxScan(_, var) | Self::IxJoin(IxJoin { rhs_label: var, .. }, _) => {
                var == label
            }
            _ => false,
        })
    }

    /// How many fields do the tuples returned by this plan have?
    fn nfields(&self) -> usize {
        match self {
            Self::TableScan(..) | Self::IxScan(..) | Self::IxJoin(_, Semi::Rhs) => 1,
            Self::Filter(input, _) => input.nfields(),
            Self::IxJoin(join, Semi::Lhs) => join.lhs.nfields(),
            Self::IxJoin(join, Semi::All) => join.lhs.nfields() + 1,
            Self::HashJoin(join, Semi::Rhs) => join.rhs.nfields(),
            Self::HashJoin(join, Semi::Lhs) => join.lhs.nfields(),
            Self::HashJoin(join, Semi::All) => join.lhs.nfields() + join.rhs.nfields(),
            Self::NLJoin(lhs, rhs) => lhs.nfields() + rhs.nfields(),
        }
    }

    /// What is the position of this label in the return tuple?
    pub(crate) fn position(&self, label: &Label) -> Option<usize> {
        self.labels()
            .into_iter()
            .enumerate()
            .find(|(_, name)| name == label)
            .map(|(i, _)| i)
    }

    /// Returns the names of the relvars that this operation returns
    fn labels(&self) -> Vec<Label> {
        fn find(plan: &PhysicalPlan, labels: &mut Vec<Label>) {
            match plan {
                PhysicalPlan::TableScan(_, alias)
                | PhysicalPlan::IxScan(_, alias)
                | PhysicalPlan::IxJoin(IxJoin { rhs_label: alias, .. }, Semi::Rhs) => {
                    labels.push(*alias);
                }
                PhysicalPlan::Filter(input, _)
                | PhysicalPlan::IxJoin(IxJoin { lhs: input, .. }, Semi::Lhs)
                | PhysicalPlan::HashJoin(HashJoin { lhs: input, .. }, Semi::Lhs)
                | PhysicalPlan::HashJoin(HashJoin { rhs: input, .. }, Semi::Rhs) => {
                    find(input, labels);
                }
                PhysicalPlan::IxJoin(IxJoin { lhs, rhs_label, .. }, Semi::All) => {
                    find(lhs, labels);
                    labels.push(*rhs_label);
                }
                PhysicalPlan::NLJoin(lhs, rhs) | PhysicalPlan::HashJoin(HashJoin { lhs, rhs, .. }, Semi::All) => {
                    find(lhs, labels);
                    find(rhs, labels);
                }
            }
        }
        let mut labels = vec![];
        find(self, &mut labels);
        labels
    }

    /// Is this operator a table scan with optional label?
    pub fn is_table_scan(&self, label: Option<&Label>) -> bool {
        match self {
            Self::TableScan(_, var) => label.map(|label| var == label).unwrap_or(true),
            _ => false,
        }
    }

    /// Plain snapshots may scan their table, with or without a row limit.
    /// An index join may also enumerate its driving input once; its lookup
    /// input is probed by index per row.
    pub fn requires_unindexed_scan(&self) -> bool {
        if let Self::TableScan(scan, _) = self {
            return scan.delta.is_some();
        }
        fn disallowed(plan: &PhysicalPlan, index_join_driver: bool) -> bool {
            match plan {
                PhysicalPlan::IxScan(..) => false,
                PhysicalPlan::TableScan(..) => !index_join_driver,
                PhysicalPlan::Filter(input, _) => disallowed(input, index_join_driver),
                PhysicalPlan::IxJoin(join, _) => disallowed(&join.lhs, true),
                // A lookup elsewhere in the plan doesn't excuse a separate
                // sequential scan on an unindexed join input.
                PhysicalPlan::HashJoin(..) | PhysicalPlan::NLJoin(..) => plan.has_table_scan(None),
            }
        }
        disallowed(self, false)
    }

    /// Does this plan scan a table with optional label?
    pub fn has_table_scan(&self, label: Option<&Label>) -> bool {
        self.any(&|plan| match plan {
            Self::TableScan(_, var) => label.map(|label| var == label).unwrap_or(true),
            _ => false,
        })
    }

    /// Is this operator a filter?
    fn is_filter(&self) -> bool {
        matches!(self, Self::Filter(..))
    }

    /// Does this plan contain a filter?
    pub fn has_filter(&self) -> bool {
        self.any(&|plan| plan.is_filter())
    }

    /// Is this operator a scan, index or otherwise, of a delta table?
    pub fn is_delta_scan(&self) -> bool {
        match self {
            Self::TableScan(scan, _) => scan.delta.is_some(),
            Self::IxScan(scan, _) => scan.delta.is_some(),
            Self::Filter(input, _) => input.is_delta_scan(),
            _ => false,
        }
    }

    /// If this plan has any simple equality filters such as `x = 0`,
    /// this method returns the values along with the appropriate table and column.
    /// Note, this excludes compound equality filters such as `x = 0 and y = 1`.
    /// Note, this must be called on an optimized plan.
    /// Hence we must assume index scans have already been generated.
    pub fn search_args(&self, params: &impl ParamResolver) -> Vec<(TableId, ColId, AlgebraicValue)> {
        let mut args = vec![];
        self.visit(&mut |op| match op {
            PhysicalPlan::IxScan(scan, _) => {
                if let Some((col_id, value)) = scan.single_col_point(params) {
                    args.push((scan.schema.table_id, col_id, value));
                }
            }
            PhysicalPlan::Filter(input, PhysicalExpr::BinOp(BinOp::Eq, a, b)) => {
                if let (PhysicalExpr::Field(field), Some(value)) = (&**a, b.const_or_param_value(params)) {
                    input.visit(&mut |op| match op {
                        PhysicalPlan::TableScan(scan, name) if *name == field.label => {
                            args.push((scan.schema.table_id, field.field_pos.into(), value.clone()));
                        }
                        _ => {}
                    });
                }
            }
            _ => {}
        });
        args
    }

    /// Does this plan select or return whole (unprojected) rows from a single table?
    pub fn return_table(&self) -> Option<Arc<TableSchema>> {
        match self {
            Self::TableScan(scan, _) => Some(scan.schema.clone()),
            Self::IxScan(scan, _) => Some(scan.schema.clone()),
            Self::Filter(input, _) => input.return_table(),
            Self::IxJoin(join, Semi::Lhs) => join.lhs.return_table(),
            Self::IxJoin(join, Semi::Rhs) => Some(join.rhs.clone()),
            Self::HashJoin(join, Semi::Lhs) => join.lhs.return_table(),
            Self::HashJoin(join, Semi::Rhs) => join.rhs.return_table(),
            Self::IxJoin(_, Semi::All) | Self::HashJoin(_, Semi::All) | Self::NLJoin(..) => None,
        }
    }

    /// Returns the [`TableSchema`] for a return label.
    /// Returns `None` if the plan does not return this label.
    pub fn find_table_schema(&self, name: &Label) -> Option<Arc<TableSchema>> {
        match self {
            Self::TableScan(scan, label) if name == label => Some(scan.schema.clone()),
            Self::IxScan(scan, label) if name == label => Some(scan.schema.clone()),
            Self::Filter(input, _) => input.find_table_schema(name),
            Self::IxJoin(join, Semi::Rhs | Semi::All) if name == &join.rhs_label => Some(join.rhs.clone()),
            Self::IxJoin(join, Semi::Lhs | Semi::All) => join.lhs.find_table_schema(name),
            Self::HashJoin(join, Semi::Lhs) => join.lhs.find_table_schema(name),
            Self::HashJoin(join, Semi::Rhs) => join.rhs.find_table_schema(name),
            Self::HashJoin(HashJoin { lhs, rhs, .. }, Semi::All) | Self::NLJoin(lhs, rhs) => {
                lhs.find_table_schema(name).or_else(|| rhs.find_table_schema(name))
            }
            _ => None,
        }
    }

    /// Does this plan select or return whole (unprojected) rows from a view?
    pub fn returns_view_table(&self) -> bool {
        self.return_table().is_some_and(|schema| schema.is_view())
    }

    /// Does this plan read from an (anonymous) view?
    pub fn reads_from_view(&self, anonymous: bool) -> bool {
        self.any(&|plan| match plan {
            Self::TableScan(scan, _) if anonymous => scan.schema.is_anonymous_view(),
            Self::TableScan(scan, _) => scan.schema.is_view() && !scan.schema.is_anonymous_view(),
            Self::IxScan(scan, _) if anonymous => scan.schema.is_anonymous_view(),
            Self::IxScan(scan, _) => scan.schema.is_view() && !scan.schema.is_anonymous_view(),
            Self::IxJoin(join, _) if anonymous => join.rhs.is_anonymous_view(),
            Self::IxJoin(join, _) => join.rhs.is_view() && !join.rhs.is_anonymous_view(),
            _ => false,
        })
    }

    /// Does this plan use an event table as the lookup (rhs) table in a semi-join?
    ///
    /// Note, we only care about index joins because this method is only relevant for subscriptions,
    /// and index joins are the only type of join allowed in subscriptions.
    pub fn reads_from_event_table(&self) -> bool {
        self.any(&|plan| match plan {
            Self::IxJoin(join, _) => join.rhs.is_event,
            _ => false,
        })
    }
}

/// Scan a table row by row, returning row ids
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableScan {
    /// The table on which this index is defined
    pub schema: Arc<TableSchema>,
    /// Limit the number of rows scanned
    pub limit: Option<u64>,
    /// Is this a delta table?
    pub delta: Option<Delta>,
}

/// Fetch and return row ids from a btree index
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IxScan {
    /// The table on which this index is defined
    pub schema: Arc<TableSchema>,
    /// Limit the number of rows scanned
    pub limit: Option<u64>,
    /// Is this an index scan over a delta table?
    pub delta: Option<Delta>,
    /// The index id
    pub index_id: IndexId,
    /// The expression used to probe the index.
    pub probe: IndexProbe,
}

/// The key expression for an index scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexProbe {
    Point(PhysicalExpr),
    /// Distinct literal keys of a single-column index, sorted at plan time.
    Points(Box<[AlgebraicValue]>),
    /// A bounded scan of an ordered index. Hash indexes cannot seek ranges.
    Range(Bound<PhysicalExpr>, Bound<PhysicalExpr>),
}

/// A join of two relations on a single equality condition.
/// It builds a hash table for the rhs and streams the lhs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashJoin {
    pub lhs: Box<PhysicalPlan>,
    pub rhs: Box<PhysicalPlan>,
    pub lhs_field: TupleField,
    pub rhs_field: TupleField,
    pub unique: bool,
}

/// An index join is a left deep join tree,
/// where the lhs is a relation,
/// and the rhs is a relvar or base table,
/// whose rows are fetched using an index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IxJoin {
    /// The lhs input used to probe the index
    pub lhs: Box<PhysicalPlan>,
    /// The rhs indexed table
    pub rhs: Arc<TableSchema>,
    /// The rhs relvar label
    pub rhs_label: Label,
    /// The index id
    pub rhs_index: IndexId,
    /// Is the index a unique constraint index?
    pub unique: bool,
    /// The point expression for computing probe values from the lhs.
    pub probe: PhysicalExpr,
    // Is the rhs a delta table?
    pub rhs_delta: Option<Delta>,
}

/// Build a single physical key expression for an index probe.
///
/// Single-column keys are represented directly. Composite keys are represented
/// as products and evaluated at runtime. This intentionally does not fold
/// all-literal products in the physical plan.
pub fn index_key_expr(mut parts: Vec<PhysicalExpr>) -> PhysicalExpr {
    if parts.len() == 1 {
        parts.pop().unwrap()
    } else {
        PhysicalExpr::Product(parts)
    }
}

fn schema_index_cols(schema: &TableSchema, index_id: IndexId) -> ColOrCols<'_> {
    schema
        .indexes
        .iter()
        .find(|index| index.index_id == index_id)
        .expect("physical plan referenced missing index")
        .index_algorithm
        .columns()
}

fn align_index_key_components<'a>(
    cols: ColOrCols<'_>,
    expr: &'a PhysicalExpr,
) -> Option<Vec<(ColId, &'a PhysicalExpr)>> {
    let cols = cols.iter().collect::<Vec<_>>();
    match expr {
        PhysicalExpr::Product(parts) if parts.len() == cols.len() => Some(cols.into_iter().zip(parts.iter()).collect()),
        _ if cols.len() == 1 => Some(vec![(cols[0], expr)]),
        _ => None,
    }
}

impl IndexProbe {
    pub fn visit(&self, f: &mut impl FnMut(&PhysicalExpr)) {
        match self {
            Self::Point(expr) => expr.visit(f),
            Self::Points(_) => {}
            Self::Range(lower, upper) => {
                match lower {
                    Bound::Included(expr) | Bound::Excluded(expr) => expr.visit(f),
                    Bound::Unbounded => {}
                }
                match upper {
                    Bound::Included(expr) | Bound::Excluded(expr) => expr.visit(f),
                    Bound::Unbounded => {}
                }
            }
        }
    }

    pub fn visit_mut(&mut self, f: &mut impl FnMut(&mut PhysicalExpr)) {
        match self {
            Self::Point(expr) => expr.visit_mut(f),
            Self::Points(_) => {}
            Self::Range(lower, upper) => {
                match lower {
                    Bound::Included(expr) | Bound::Excluded(expr) => expr.visit_mut(f),
                    Bound::Unbounded => {}
                }
                match upper {
                    Bound::Included(expr) | Bound::Excluded(expr) => expr.visit_mut(f),
                    Bound::Unbounded => {}
                }
            }
        }
    }
}

impl IxScan {
    pub fn index_cols(&self) -> ColOrCols<'_> {
        schema_index_cols(&self.schema, self.index_id)
    }

    pub fn literal_eq_terms(&self) -> Option<Vec<(ColId, AlgebraicValue)>> {
        self.point_terms(|expr| match expr {
            PhysicalExpr::Value(value) => Some(value.clone()),
            _ => None,
        })
    }

    pub fn single_col_point(&self, params: &impl ParamResolver) -> Option<(ColId, AlgebraicValue)> {
        let terms = self.point_terms(|expr| expr.const_or_param_value(params))?;
        let [(col, value)] = terms.as_slice() else {
            return None;
        };
        Some((*col, value.clone()))
    }

    fn point_terms(
        &self,
        mut value_of: impl FnMut(&PhysicalExpr) -> Option<AlgebraicValue>,
    ) -> Option<Vec<(ColId, AlgebraicValue)>> {
        let IndexProbe::Point(expr) = &self.probe else {
            return None;
        };

        let mut terms = Vec::new();
        for (col, expr) in align_index_key_components(self.index_cols(), expr)? {
            terms.push((col, value_of(expr)?));
        }
        Some(terms)
    }
}

impl IxJoin {
    pub fn index_cols(&self) -> ColOrCols<'_> {
        schema_index_cols(&self.rhs, self.rhs_index)
    }

    pub fn probe_field_components(&self) -> Vec<(ColId, &TupleField)> {
        align_index_key_components(self.index_cols(), &self.probe)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(col, expr)| match expr {
                PhysicalExpr::Field(field) => Some((col, field)),
                _ => None,
            })
            .collect()
    }

    pub fn single_probe_field(&self) -> Option<(ColId, &TupleField)> {
        let fields = self.probe_field_components();
        let [(col, field)] = fields.as_slice() else {
            return None;
        };
        Some((*col, *field))
    }
}

/// Is this a semijoin?
/// If so, which side is projected?
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Semi {
    Lhs,
    Rhs,
    All,
}

/// A physical scalar expression
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PhysicalExpr {
    /// An n-ary logic expression
    LogOp(LogOp, Vec<PhysicalExpr>),
    /// A composite value expression, used primarily for multi-column index keys.
    Product(Vec<PhysicalExpr>),
    /// A binary expression
    BinOp(BinOp, Box<PhysicalExpr>, Box<PhysicalExpr>),
    /// A constant algebraic value
    Value(AlgebraicValue),
    /// A runtime parameter.
    Param(ParamSlot, AlgebraicType),
    /// A field projection expression
    Field(TupleField),
}

/// A trait for projecting values from a tuple.
/// This is needed because not all tuples are created equal.
/// Some operators return [RowRef]s.
/// Some joins return tuples of combined [RowRef]s.
pub trait ProjectField {
    fn project(&self, field: &TupleField) -> AlgebraicValue;
}

impl ProjectField for RowRef<'_> {
    fn project(&self, field: &TupleField) -> AlgebraicValue {
        self.read_col(field.field_pos).unwrap()
    }
}

impl ProjectField for &'_ ProductValue {
    fn project(&self, field: &TupleField) -> AlgebraicValue {
        self.elements[field.field_pos].clone()
    }
}

impl PhysicalExpr {
    pub fn const_or_param_value(&self, params: &impl ParamResolver) -> Option<AlgebraicValue> {
        match self {
            Self::Value(value) => Some(value.clone()),
            Self::Param(param, ty) => Some(params.resolve_param(*param, ty)),
            _ => None,
        }
    }

    /// Walks the expression tree and calls `f` on every subexpression
    pub fn visit(&self, f: &mut impl FnMut(&Self)) {
        f(self);
        match self {
            Self::BinOp(_, a, b) => {
                a.visit(f);
                b.visit(f);
            }
            Self::LogOp(_, exprs) => {
                for expr in exprs {
                    expr.visit(f);
                }
            }
            Self::Product(exprs) => {
                for expr in exprs {
                    expr.visit(f);
                }
            }
            _ => {}
        }
    }

    /// Walks the expression tree and calls `f` on every subexpression
    pub fn visit_mut(&mut self, f: &mut impl FnMut(&mut Self)) {
        f(self);
        match self {
            Self::BinOp(_, a, b) => {
                a.visit_mut(f);
                b.visit_mut(f);
            }
            Self::LogOp(_, exprs) => {
                for expr in exprs {
                    expr.visit_mut(f);
                }
            }
            Self::Product(exprs) => {
                for expr in exprs {
                    expr.visit_mut(f);
                }
            }
            _ => {}
        }
    }

    /// Applies the transformation `f` to all subplans
    pub fn map(self, f: &impl Fn(Self) -> Self) -> Self {
        match f(self) {
            value @ Self::Value(..) => value,
            param @ Self::Param(..) => param,
            field @ Self::Field(..) => field,
            Self::BinOp(op, a, b) => Self::BinOp(op, Box::new(a.map(f)), Box::new(b.map(f))),
            Self::LogOp(op, exprs) => Self::LogOp(op, exprs.into_iter().map(|expr| expr.map(f)).collect()),
            Self::Product(exprs) => Self::Product(exprs.into_iter().map(|expr| expr.map(f)).collect()),
        }
    }

    /// Evaluate this boolean expression over `row` with runtime parameters.
    pub fn eval_bool_with_params(
        &self,
        row: &impl ProjectField,
        params: &impl ParamResolver,
        bytes_scanned: &mut usize,
    ) -> bool {
        if let Self::BinOp(op, lhs, rhs) = self
            && let (Self::Field(field), Self::Value(literal)) = (&**lhs, &**rhs)
        {
            let value = row.project(field);
            *bytes_scanned += value.size_of();
            return Self::compare(*op, &value, literal);
        }
        self.eval_with_params(row, params, bytes_scanned)
            .as_bool()
            .copied()
            .unwrap_or(false)
    }

    fn compare(op: BinOp, a: &AlgebraicValue, b: &AlgebraicValue) -> bool {
        match op {
            BinOp::Eq => a == b,
            BinOp::Ne => a != b,
            BinOp::Lt => a < b,
            BinOp::Lte => a <= b,
            BinOp::Gt => a > b,
            BinOp::Gte => a >= b,
        }
    }

    /// Evaluate this expression over `row` with runtime parameters.
    pub fn eval_with_params<'a>(
        &'a self,
        row: &impl ProjectField,
        params: &impl ParamResolver,
        bytes_scanned: &mut usize,
    ) -> Cow<'a, AlgebraicValue> {
        let into = |b| Cow::Owned(AlgebraicValue::Bool(b));
        match self {
            Self::BinOp(op, a, b) => into(Self::compare(
                *op,
                &a.eval_with_params(row, params, bytes_scanned),
                &b.eval_with_params(row, params, bytes_scanned),
            )),
            Self::LogOp(LogOp::And, exprs) => into(
                exprs
                    .iter()
                    // ALL is equivalent to AND
                    .all(|expr| expr.eval_bool_with_params(row, params, bytes_scanned)),
            ),
            Self::LogOp(LogOp::Or, exprs) => into(
                exprs
                    .iter()
                    // ANY is equivalent to OR
                    .any(|expr| expr.eval_bool_with_params(row, params, bytes_scanned)),
            ),
            Self::Product(exprs) => Cow::Owned(AlgebraicValue::product(
                exprs
                    .iter()
                    .map(|expr| expr.eval_with_params(row, params, bytes_scanned).into_owned())
                    .collect::<ProductValue>(),
            )),
            Self::Field(field) => {
                let value = row.project(field);
                *bytes_scanned += value.size_of();
                Cow::Owned(value)
            }
            Self::Param(param, ty) => Cow::Owned(params.resolve_param(*param, ty)),
            Self::Value(v) => Cow::Borrowed(v),
        }
    }

    /// Flatten nested ANDs and ORs
    fn flatten(self) -> Self {
        match self {
            Self::LogOp(op, exprs) => Self::LogOp(
                op,
                exprs
                    .into_iter()
                    .map(Self::flatten)
                    .flat_map(|expr| match expr {
                        Self::LogOp(nested, exprs) if nested == op => exprs,
                        _ => vec![expr],
                    })
                    .collect(),
            ),
            Self::BinOp(op, a, b) => Self::BinOp(op, Box::new(a.flatten()), Box::new(b.flatten())),
            Self::Product(exprs) => Self::Product(exprs.into_iter().map(Self::flatten).collect()),
            Self::Field(..) | Self::Value(..) | Self::Param(..) => self,
        }
    }
}

/// A physical context for the result of a query compilation.
pub struct PhysicalCtx<'a> {
    pub plan: ProjectListPlan,
    pub sql: &'a str,
    pub source: StatementSource,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pretty_assertions::assert_eq;
    use spacetimedb_expr::{
        check::{SchemaView, TypingResult},
        expr::ProjectName,
        statement::{parse_and_type_sql, Statement},
    };
    use spacetimedb_lib::{
        db::auth::{StAccess, StTableType},
        identity::AuthCtx,
        AlgebraicType, AlgebraicValue,
    };
    use spacetimedb_primitives::{ColId, ColList, ColSet, TableId};
    use spacetimedb_schema::{
        def::{BTreeAlgorithm, ConstraintData, IndexAlgorithm, UniqueConstraintData},
        identifier::Identifier,
        schema::{ColumnSchema, ConstraintSchema, IndexSchema, TableOrViewSchema, TableSchema},
        table_name::TableName,
    };
    use spacetimedb_sql_parser::ast::BinOp;

    use crate::{
        compile::{compile_select, compile_select_list},
        plan::{IndexProbe, IxScan, PhysicalPlan, ProjectListPlan, Semi, TupleField},
    };

    use super::{PhysicalExpr, ProjectPlan, TableScan};

    struct SchemaViewer {
        schemas: Vec<Arc<TableOrViewSchema>>,
    }

    impl SchemaView for SchemaViewer {
        fn table_id(&self, name: &str) -> Option<TableId> {
            self.schemas
                .iter()
                .find(|schema| schema.table_name.as_ref() == name)
                .map(|schema| schema.table_id)
        }

        fn schema_for_table(&self, table_id: TableId) -> Option<Arc<TableOrViewSchema>> {
            self.schemas.iter().find(|schema| schema.table_id == table_id).cloned()
        }

        fn rls_rules_for_table(&self, _: TableId) -> anyhow::Result<Vec<Box<str>>> {
            Ok(vec![])
        }
    }

    fn schema(
        table_id: TableId,
        table_name: &str,
        columns: &[(&str, AlgebraicType)],
        indexes: &[&[usize]],
        unique: &[&[usize]],
        primary_key: Option<usize>,
    ) -> TableOrViewSchema {
        TableOrViewSchema::from(Arc::new(TableSchema::new(
            table_id,
            TableName::new(Identifier::for_test(table_name)),
            None,
            columns
                .iter()
                .enumerate()
                .map(|(i, (name, ty))| ColumnSchema {
                    table_id,
                    col_name: Identifier::for_test(*name),
                    col_pos: i.into(),
                    col_type: ty.clone(),
                    alias: None,
                })
                .collect(),
            indexes
                .iter()
                .enumerate()
                .map(|(i, cols)| IndexSchema {
                    table_id,
                    index_id: i.into(),
                    index_name: "".into(),
                    index_algorithm: IndexAlgorithm::BTree(BTreeAlgorithm {
                        columns: ColList::from_iter(cols.iter().copied()),
                    }),
                    alias: None,
                })
                .collect(),
            unique
                .iter()
                .enumerate()
                .map(|(i, cols)| ConstraintSchema {
                    table_id,
                    constraint_id: i.into(),
                    constraint_name: "".into(),
                    data: ConstraintData::Unique(UniqueConstraintData {
                        columns: ColSet::from_iter(cols.iter().copied()),
                    }),
                })
                .collect(),
            vec![],
            StTableType::User,
            StAccess::Public,
            None,
            primary_key.map(ColId::from),
            false,
            None,
        )))
    }

    /// A wrapper around [spacetimedb_expr::check::parse_and_type_sub] that takes a dummy [AuthCtx]
    fn parse_and_type_sub(sql: &str, tx: &impl SchemaView) -> TypingResult<ProjectName> {
        spacetimedb_expr::check::parse_and_type_sub(sql, tx, &AuthCtx::for_testing()).map(|(plan, _)| plan)
    }

    fn assert_join_probe(join: &super::IxJoin, rhs_col: ColId, lhs_field_pos: usize) {
        assert_eq!(
            join.single_probe_field().map(|(col, field)| (col, field.field_pos)),
            Some((rhs_col, lhs_field_pos))
        );
    }

    fn value(value: AlgebraicValue) -> PhysicalExpr {
        PhysicalExpr::Value(value)
    }

    fn product(values: Vec<AlgebraicValue>) -> PhysicalExpr {
        PhysicalExpr::Product(values.into_iter().map(value).collect())
    }

    /// No rewrites applied to a simple table scan
    #[test]
    fn table_scan_noop() {
        let t_id = TableId(1);

        let t = Arc::new(schema(
            t_id,
            "t",
            &[("id", AlgebraicType::U64), ("x", AlgebraicType::U64)],
            &[&[0]],
            &[&[0]],
            Some(0),
        ));

        let db = SchemaViewer {
            schemas: vec![t.clone()],
        };

        let sql = "select * from t";

        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        match pp {
            ProjectPlan::None(PhysicalPlan::TableScan(TableScan { schema, .. }, _)) => {
                assert_eq!(schema.table_id, t_id);
            }
            proj => panic!("unexpected project: {proj:#?}"),
        };
    }

    #[test]
    fn require_index_admits_index_join_drivers_and_indexed_filters() {
        let mut db = SchemaViewer {
            schemas: vec![Arc::new(schema(
                TableId(1),
                "location_state",
                &[
                    ("entity_id", AlgebraicType::U64),
                    ("chunk_index", AlgebraicType::U64),
                    ("dimension", AlgebraicType::U64),
                ],
                &[&[0], &[1]],
                &[&[0]],
                Some(0),
            ))],
        };
        let tables = ["building_state", "portal_state", "claim_tile_state"];
        for (i, table) in tables.iter().enumerate() {
            db.schemas.push(Arc::new(schema(
                TableId(i as u32 + 2),
                table,
                &[("entity_id", AlgebraicType::U64), ("dimension", AlgebraicType::U64)],
                &[&[0]],
                &[&[0]],
                Some(0),
            )));
        }
        let requires_scan = |sql: &str| {
            compile_select(parse_and_type_sub(sql, &db).unwrap())
                .optimize()
                .unwrap()
                .requires_unindexed_scan()
        };
        // The WebSocket parser doesn't accept SQL LIMIT today. Exercise the
        // optimized scan shape directly so the index policy remains independent.
        let ProjectPlan::None(PhysicalPlan::TableScan(mut scan, label)) =
            compile_select(parse_and_type_sub("SELECT * FROM location_state", &db).unwrap())
                .optimize()
                .unwrap()
        else {
            panic!("expected a plain table scan");
        };
        scan.limit = Some(10);
        assert!(!PhysicalPlan::TableScan(scan, label).requires_unindexed_scan());
        for table in tables {
            let join = format!("SELECT location_state.* FROM location_state JOIN {table} ON {table}.entity_id = location_state.entity_id");
            assert!(!requires_scan(&join), "{join}");
            let filtered = format!("{join} WHERE location_state.chunk_index = 5");
            assert!(!requires_scan(&filtered), "{filtered}");
        }
        for (sql, rejected) in [
            ("SELECT * FROM location_state", false),
            ("SELECT * FROM location_state WHERE chunk_index = 5", false),
            ("SELECT * FROM location_state WHERE chunk_index = 5 AND dimension = 2", false),
            ("SELECT * FROM location_state WHERE dimension = 2", true),
            ("SELECT location_state.* FROM location_state JOIN building_state ON building_state.dimension = location_state.dimension", true),
        ] {
            assert_eq!(requires_scan(sql), rejected, "{sql}");
        }
    }

    /// Both join keys are indexed and unique, but optimization has no table
    /// cardinality statistics: reversing FROM/JOIN reverses the driving scan.
    /// This matters to the row-limit estimator even when the projected table
    /// and the query's results are unchanged.
    #[test]
    fn indexed_join_driving_table_follows_from_order() {
        let large_id = TableId(1);
        let small_id = TableId(2);
        let db = SchemaViewer {
            schemas: vec![
                Arc::new(schema(
                    large_id,
                    "large",
                    &[("id", AlgebraicType::U64)],
                    &[&[0]],
                    &[&[0]],
                    Some(0),
                )),
                Arc::new(schema(
                    small_id,
                    "small",
                    &[("id", AlgebraicType::U64)],
                    &[&[0]],
                    &[&[0]],
                    Some(0),
                )),
            ],
        };
        for (sql, expected_driver, expected_lookup) in [
            (
                "select small.* from large join small on large.id = small.id",
                large_id,
                small_id,
            ),
            (
                "select small.* from small join large on small.id = large.id",
                small_id,
                large_id,
            ),
        ] {
            let plan = compile_select(parse_and_type_sub(sql, &db).unwrap())
                .optimize()
                .unwrap();
            let PhysicalPlan::IxJoin(join, _) = plan.physical_plan() else {
                panic!("expected index join for {sql}: {plan:#?}");
            };
            assert!(join.unique);
            assert_eq!(join.rhs.table_id, expected_lookup);
            let PhysicalPlan::TableScan(scan, _) = &*join.lhs else {
                panic!("expected driving table scan for {sql}: {plan:#?}");
            };
            assert_eq!(scan.schema.table_id, expected_driver);
        }
    }

    /// Reproduce the location/building join with the reported index column
    /// layouts and unique entity_id constraints. Unreferenced column types do
    /// not affect this query; the entity_id columns are the only join fields.
    #[test]
    fn location_building_join_uses_unique_entity_index_and_follows_from_order() {
        let location_id = TableId(1);
        let building_id = TableId(2);
        let db = SchemaViewer {
            schemas: vec![
                Arc::new(schema(
                    location_id,
                    "location_state",
                    &[
                        ("entity_id", AlgebraicType::U64),
                        ("chunk_index", AlgebraicType::U64),
                        ("x", AlgebraicType::U64),
                        ("z", AlgebraicType::U64),
                    ],
                    &[&[1], &[2, 3, 1], &[0]],
                    &[&[0]],
                    Some(0),
                )),
                Arc::new(schema(
                    building_id,
                    "building_state",
                    &[
                        ("entity_id", AlgebraicType::U64),
                        ("claim_entity_id", AlgebraicType::U64),
                        ("unused", AlgebraicType::U64),
                        ("building_description_id", AlgebraicType::U64),
                        ("constructed_by_player_entity_id", AlgebraicType::U64),
                    ],
                    &[&[3], &[4, 3], &[1], &[0]],
                    &[&[0]],
                    Some(0),
                )),
            ],
        };
        for (sql, driver, lookup, index) in [
            (
                "SELECT location_state.* FROM location_state JOIN building_state \
                 ON location_state.entity_id = building_state.entity_id",
                location_id,
                building_id,
                3usize,
            ),
            (
                "SELECT location_state.* FROM building_state JOIN location_state \
                 ON location_state.entity_id = building_state.entity_id",
                building_id,
                location_id,
                2usize,
            ),
        ] {
            let plan = compile_select(parse_and_type_sub(sql, &db).unwrap())
                .optimize()
                .unwrap();
            let PhysicalPlan::IxJoin(join, _) = plan.physical_plan() else {
                panic!("expected entity_id index join for {sql}: {plan:#?}");
            };
            assert!(join.unique, "entity_id uniqueness must be recognized");
            assert_eq!(join.rhs.table_id, lookup);
            assert_eq!(join.rhs_index, index.into());
            let PhysicalPlan::TableScan(scan, _) = &*join.lhs else {
                panic!("expected driving scan for {sql}: {plan:#?}");
            };
            assert_eq!(scan.schema.table_id, driver);
            for (location_rows, building_rows) in [
                (Some(1_000_000), Some(1_000)),
                (Some(1_000), Some(1_000_000)),
                (Some(1_000), Some(0)),
                (Some(100), Some(100)),
                (None, Some(1)),
                (Some(100), None),
            ] {
                let counts = |id| {
                    if id == location_id {
                        location_rows
                    } else {
                        building_rows
                    }
                };
                let expected_driver = match (location_rows, building_rows) {
                    (Some(l), Some(b)) if l < b => location_id,
                    (Some(l), Some(b)) if b < l => building_id,
                    _ => driver,
                };
                let plan = compile_select(parse_and_type_sub(sql, &db).unwrap())
                    .optimize_with_row_counts(&counts)
                    .unwrap();
                let PhysicalPlan::IxJoin(join, semi) = plan.physical_plan() else {
                    panic!("expected index join: {plan:#?}");
                };
                let PhysicalPlan::TableScan(scan, _) = &*join.lhs else {
                    panic!("expected driving scan: {plan:#?}");
                };
                assert_eq!(scan.schema.table_id, expected_driver);
                assert!(join.unique);
                // The selected table remains location_state after swapping.
                if expected_driver == building_id {
                    assert_eq!(join.rhs.table_id, location_id);
                    assert_eq!(*semi, Semi::Rhs);
                    assert_eq!(join.rhs_index, 2usize.into());
                } else {
                    assert_eq!(join.rhs.table_id, building_id);
                    assert_eq!(*semi, Semi::Lhs);
                    assert_eq!(join.rhs_index, 3usize.into());
                }
            }
        }
    }

    #[test]
    fn row_count_join_preserves_explicit_projection_positions() {
        let db = SchemaViewer {
            schemas: vec![
                Arc::new(schema(
                    TableId(1),
                    "a",
                    &[("id", AlgebraicType::U64)],
                    &[&[0]],
                    &[&[0]],
                    Some(0),
                )),
                Arc::new(schema(
                    TableId(2),
                    "b",
                    &[("id", AlgebraicType::U64)],
                    &[&[0]],
                    &[&[0]],
                    Some(0),
                )),
            ],
        };
        for sql in [
            "select a.id as a_id, b.id as b_id from a join b on a.id = b.id",
            "select a.id as a_id, b.id as b_id from b join a on a.id = b.id",
        ] {
            let Statement::Select(stmt) = parse_and_type_sql(sql, &db, &AuthCtx::for_testing()).unwrap() else {
                panic!("expected select");
            };
            let plan = compile_select_list(stmt)
                .optimize_with_row_counts(&|id| Some(if id == TableId(1) { 1000 } else { 1 }))
                .unwrap();
            let ProjectListPlan::List(plans, fields) = plan else {
                panic!("expected explicit projection");
            };
            let PhysicalPlan::IxJoin(join, Semi::All) = &plans[0] else {
                panic!("expected full index join");
            };
            assert_eq!(join.rhs.table_id, TableId(1));
            assert_eq!(fields[0].label, join.rhs_label);
            assert_eq!(fields[0].label_pos, Some(1));
            assert_eq!(fields[1].label_pos, Some(0));
        }
    }

    #[test]
    fn row_count_join_reordering_is_narrowly_scoped() {
        let make_schema = |id, name| {
            schema(
                id,
                name,
                &[("id", AlgebraicType::U64), ("value", AlgebraicType::U64)],
                &[&[0]],
                &[&[0]],
                Some(0),
            )
        };
        let sql = "select a.* from a join b on a.id = b.id";
        let counts = |id| Some(if id == TableId(1) { 1000 } else { 1 });
        for excluded in 0..5 {
            let mut a = (*make_schema(TableId(1), "a").inner()).clone();
            let b = make_schema(TableId(2), "b");
            match excluded {
                0 => a.constraints.clear(),
                1 => a.indexes.clear(),
                2 => a.is_event = true,
                _ => {}
            }
            let db = SchemaViewer {
                schemas: vec![Arc::new(Arc::new(a).into()), Arc::new(b)],
            };
            let mut plan = compile_select(parse_and_type_sub(sql, &db).unwrap());
            let (ProjectPlan::None(input) | ProjectPlan::Name(input, ..)) = &mut plan;
            if let PhysicalPlan::HashJoin(join, _) = input {
                if let PhysicalPlan::TableScan(scan, _) = &mut *join.lhs {
                    match excluded {
                        3 => scan.limit = Some(10),
                        4 => scan.delta = Some(spacetimedb_lib::query::Delta::Inserts),
                        _ => {}
                    }
                }
            }
            let ordinary = plan.clone().optimize().unwrap();
            let counted = plan.optimize_with_row_counts(&counts).unwrap();
            assert_eq!(format!("{ordinary:?}"), format!("{counted:?}"));
        }
        let db = SchemaViewer {
            schemas: vec![
                Arc::new(make_schema(TableId(1), "a")),
                Arc::new(make_schema(TableId(2), "b")),
                Arc::new(make_schema(TableId(3), "c")),
            ],
        };
        for sql in [
            "select a.* from a join b on a.id = b.id where a.value = 5",
            "select a.* from a join b on a.id = b.id join c on b.id = c.id",
        ] {
            let plan = compile_select(parse_and_type_sub(sql, &db).unwrap());
            let ordinary = plan.clone().optimize().unwrap();
            let counted = plan.optimize_with_row_counts(&counts).unwrap();
            assert_eq!(format!("{ordinary:?}"), format!("{counted:?}"));
        }
    }

    /// An index beginning with the join key is not sufficient for the current
    /// point-probe index-join rewrite: all index columns must be supplied.
    /// The remaining non-unique hash join is a particularly pessimistic case
    /// for the core row-limit estimator, which uses a Cartesian-product bound.
    #[test]
    fn composite_index_prefix_join_remains_hash_join() {
        let db = SchemaViewer {
            schemas: vec![
                Arc::new(schema(
                    TableId(1),
                    "a",
                    &[("id", AlgebraicType::U64), ("value", AlgebraicType::U64)],
                    &[&[0, 1]],
                    &[],
                    None,
                )),
                Arc::new(schema(
                    TableId(2),
                    "b",
                    &[("id", AlgebraicType::U64), ("value", AlgebraicType::U64)],
                    &[&[0, 1]],
                    &[],
                    None,
                )),
            ],
        };
        let sql = "select a.* from a join b on a.id = b.id";
        let plan = compile_select(parse_and_type_sub(sql, &db).unwrap())
            .optimize()
            .unwrap();
        assert!(
            matches!(
                plan.physical_plan(),
                PhysicalPlan::HashJoin(super::HashJoin { unique: false, .. }, _)
            ),
            "expected non-unique hash join for an unbound composite-index suffix: {plan:#?}"
        );
    }

    /// No rewrites applied to a table scan + filter
    #[test]
    fn filter_noop() {
        let t_id = TableId(1);

        let t = Arc::new(schema(
            t_id,
            "t",
            &[("id", AlgebraicType::U64), ("x", AlgebraicType::U64)],
            &[&[0]],
            &[&[0]],
            Some(0),
        ));

        let db = SchemaViewer {
            schemas: vec![t.clone()],
        };

        let sql = "select * from t where x = 5";

        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        match pp {
            ProjectPlan::None(PhysicalPlan::Filter(input, PhysicalExpr::BinOp(BinOp::Eq, field, value))) => {
                assert!(matches!(*field, PhysicalExpr::Field(TupleField { field_pos: 1, .. })));
                assert!(matches!(*value, PhysicalExpr::Value(AlgebraicValue::U64(5))));

                match *input {
                    PhysicalPlan::TableScan(TableScan { schema, .. }, _) => {
                        assert_eq!(schema.table_id, t_id);
                    }
                    plan => panic!("unexpected plan: {plan:#?}"),
                }
            }
            proj => panic!("unexpected project: {proj:#?}"),
        };
    }

    /// Given the following operator notation:
    ///
    /// x:  join
    /// p:  project
    /// s:  select
    /// ix: index scan
    /// rx: right index semijoin
    ///
    /// This test takes the following logical plan:
    ///
    /// ```text
    ///       p(b)
    ///        |
    ///        x
    ///       / \
    ///      x   b
    ///     / \
    ///    x   l
    ///   / \
    /// s(u) l
    ///  |
    ///  u
    /// ```
    ///
    /// And turns it into the following physical plan:
    ///
    /// ```text
    ///         rx
    ///        /  \
    ///       rx   b
    ///      /  \
    ///     rx   l
    ///    /  \
    /// ix(u)  l
    /// ```
    #[test]
    fn index_semijoins_1() {
        let u_id = TableId(1);
        let l_id = TableId(2);
        let b_id = TableId(3);

        let u = Arc::new(schema(
            u_id,
            "u",
            &[("identity", AlgebraicType::U64), ("entity_id", AlgebraicType::U64)],
            &[&[0], &[1]],
            &[&[0], &[1]],
            Some(0),
        ));

        let l = Arc::new(schema(
            l_id,
            "l",
            &[("entity_id", AlgebraicType::U64), ("chunk", AlgebraicType::U64)],
            &[&[0], &[1]],
            &[&[0]],
            Some(0),
        ));

        let b = Arc::new(schema(
            b_id,
            "b",
            &[("entity_id", AlgebraicType::U64), ("misc", AlgebraicType::U64)],
            &[&[0]],
            &[&[0]],
            Some(0),
        ));

        let db = SchemaViewer {
            schemas: vec![u.clone(), l.clone(), b.clone()],
        };

        let sql = "
            select b.*
            from u
            join l as p on u.entity_id = p.entity_id
            join l as q on p.chunk = q.chunk
            join b on q.entity_id = b.entity_id
            where u.identity = 5
        ";
        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        // Plan:
        //         rx
        //        /  \
        //       rx   b
        //      /  \
        //     rx   l
        //    /  \
        // ix(u)  l
        let plan = match pp {
            ProjectPlan::None(plan) => plan,
            proj => panic!("unexpected project: {proj:#?}"),
        };

        // Plan:
        //         rx
        //        /  \
        //       rx   b
        //      /  \
        //     rx   l
        //    /  \
        // ix(u)  l
        let plan = match plan {
            PhysicalPlan::IxJoin(join, Semi::Rhs) => {
                assert_eq!(join.rhs.table_id, b_id);
                assert!(join.unique);
                assert_join_probe(&join, ColId(0), 0);
                *join.lhs
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };

        // Plan:
        //       rx
        //      /  \
        //     rx   l
        //    /  \
        // ix(u)  l
        let plan = match plan {
            PhysicalPlan::IxJoin(join, Semi::Rhs) => {
                assert_eq!(join.rhs.table_id, l_id);
                assert!(!join.unique);
                assert_join_probe(&join, ColId(1), 1);
                *join.lhs
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };

        // Plan:
        //     rx
        //    /  \
        // ix(u)  l
        let plan = match plan {
            PhysicalPlan::IxJoin(join, Semi::Rhs) => {
                assert_eq!(join.rhs.table_id, l_id);
                assert!(join.unique);
                assert_join_probe(&join, ColId(0), 1);
                *join.lhs
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };

        // Plan: ix(u)
        match plan {
            PhysicalPlan::IxScan(IxScan { schema, probe, .. }, _) => {
                assert_eq!(probe, IndexProbe::Point(value(AlgebraicValue::U64(5))));
                assert_eq!(schema.table_id, u_id);
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        }
    }

    /// Given the following operator notation:
    ///
    /// x:  join
    /// p:  project
    /// s:  select
    /// ix: index scan
    /// rx: right index semijoin
    /// rj: right hash semijoin
    ///
    /// This test takes the following logical plan:
    ///
    /// ```text
    ///         p(p)
    ///          |
    ///          x
    ///         / \
    ///        x   p
    ///       / \
    ///      x   s(w)
    ///     / \   |
    ///    x   w  w
    ///   / \
    /// s(m) m
    ///  |
    ///  m
    /// ```
    ///
    /// And turns it into the following physical plan:
    ///
    /// ```text
    ///           rx
    ///          /  \
    ///         rj   p
    ///        /  \
    ///       rx  ix(w)
    ///      /  \
    ///     rx   w
    ///    /  \
    /// ix(m)  m
    /// ```
    #[test]
    fn index_semijoins_2() {
        let m_id = TableId(1);
        let w_id = TableId(2);
        let p_id = TableId(3);

        let m = Arc::new(schema(
            m_id,
            "m",
            &[("employee", AlgebraicType::U64), ("manager", AlgebraicType::U64)],
            &[&[0], &[1]],
            &[&[0]],
            Some(0),
        ));

        let w = Arc::new(schema(
            w_id,
            "w",
            &[("employee", AlgebraicType::U64), ("project", AlgebraicType::U64)],
            &[&[0], &[1], &[0, 1]],
            &[&[0, 1]],
            None,
        ));

        let p = Arc::new(schema(
            p_id,
            "p",
            &[("id", AlgebraicType::U64), ("name", AlgebraicType::String)],
            &[&[0]],
            &[&[0]],
            Some(0),
        ));

        let db = SchemaViewer {
            schemas: vec![m.clone(), w.clone(), p.clone()],
        };

        let sql = "
            select p.*
            from m
            join m as n on m.manager = n.manager
            join w as u on n.employee = u.employee
            join w as v on u.project = v.project
            join p on p.id = v.project
            where 5 = m.employee and 5 = v.employee
        ";
        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        // Plan:
        //           rx
        //          /  \
        //         rj   p
        //        /  \
        //       rx  ix(w)
        //      /  \
        //     rx   w
        //    /  \
        // ix(m)  m
        let plan = match pp {
            ProjectPlan::None(plan) => plan,
            proj => panic!("unexpected project: {proj:#?}"),
        };

        // Plan:
        //           rx
        //          /  \
        //         rj   p
        //        /  \
        //       rx  ix(w)
        //      /  \
        //     rx   w
        //    /  \
        // ix(m)  m
        let plan = match plan {
            PhysicalPlan::IxJoin(join, Semi::Rhs) => {
                assert_eq!(join.rhs.table_id, p_id);
                assert!(join.unique);
                assert_join_probe(&join, ColId(0), 1);
                *join.lhs
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };

        // Plan:
        //         s(v.employee = 5)
        //          |
        //          rx
        //        /    \
        //       rx     w
        //      /  \
        //     rx   w
        //    /  \
        // ix(m)  m
        let plan = match plan {
            PhysicalPlan::Filter(input, PhysicalExpr::BinOp(BinOp::Eq, lhs, rhs)) => {
                assert!(matches!(
                    (&*lhs, &*rhs),
                    (
                        PhysicalExpr::Field(TupleField { field_pos: 0, .. }),
                        PhysicalExpr::Value(AlgebraicValue::U64(5))
                    )
                ));
                *input
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };

        // Plan:
        //         rx
        //        /  \
        //       rx   w
        //      /  \
        //     rx   w
        //    /  \
        // ix(m)  m
        let plan = match plan {
            PhysicalPlan::IxJoin(join, Semi::Rhs) => {
                assert_eq!(join.rhs.table_id, w_id);
                assert!(!join.unique);
                assert_join_probe(&join, ColId(1), 1);
                *join.lhs
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };

        // Plan:
        //       rx
        //      /  \
        //     rx   w
        //    /  \
        // ix(m)  m
        let plan = match plan {
            PhysicalPlan::IxJoin(join, Semi::Rhs) => {
                assert_eq!(join.rhs.table_id, w_id);
                assert!(!join.unique);
                assert_join_probe(&join, ColId(0), 0);
                *join.lhs
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };

        // Plan:
        //     rx
        //    /  \
        // ix(m)  m
        let plan = match plan {
            PhysicalPlan::IxJoin(join, Semi::Rhs) => {
                assert_eq!(join.rhs.table_id, m_id);
                assert!(!join.unique);
                assert_join_probe(&join, ColId(1), 1);
                *join.lhs
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };

        // Plan: ix(m)
        match plan {
            PhysicalPlan::IxScan(IxScan { schema, probe, .. }, _) => {
                assert_eq!(probe, IndexProbe::Point(value(AlgebraicValue::U64(5))));
                assert_eq!(schema.table_id, m_id);
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        }
    }

    #[test]
    fn narrow_unique_integer_window() {
        use std::ops::Bound::Included;
        let table = schema(
            TableId(1),
            "t",
            &[("k", AlgebraicType::U64), ("v", AlgebraicType::U64)],
            &[&[0], &[1]],
            &[&[0]],
            None,
        );
        let db = SchemaViewer {
            schemas: vec![Arc::new(table.clone())],
        };
        let plan_for = |db: &SchemaViewer, predicate: &str| {
            let sql = format!("select * from t where {predicate}");
            compile_select(parse_and_type_sub(&sql, db).unwrap())
                .optimize()
                .unwrap()
        };
        let plan = plan_for(&db, "3 < k and k <= 9 and k < 9 and v != 2");
        let PhysicalPlan::Filter(scan, _) = plan.physical_plan() else {
            panic!("lost residual: {plan:?}")
        };
        let PhysicalPlan::IxScan(ix, _) = &**scan else {
            panic!("expected index scan: {scan:?}")
        };
        assert_eq!(
            ix.probe,
            IndexProbe::Range(Included(value(4u64.into())), Included(value(8u64.into())))
        );
        for pred in [
            "k < 9",
            "k >= 0 and k <= 262144",
            "k > 7 and k < 8",
            "k >= 2 and k < 0",
            "k > 18446744073709551615 and k <= 18446744073709551615",
            "k > 3 and v < 20",
            "v >= 3 and v <= 11",
        ] {
            assert!(
                !plan_for(&db, pred).any(&|p| matches!(p, PhysicalPlan::IxScan(..))),
                "{pred}"
            );
        }
        let wide = plan_for(&db, "k >= 0 and k < 262144");
        let secondary = plan_for(&db, "v > 2 and v <= 10");
        assert!(
            matches!(secondary.physical_plan(), PhysicalPlan::IxScan(ix, _) if matches!(ix.probe, IndexProbe::Range(..)))
        );
        assert!(
            matches!(wide.physical_plan(), PhysicalPlan::IxScan(ix, _) if matches!(ix.probe, IndexProbe::Range(..)))
        );
        let eq = plan_for(&db, "k = 4 and k >= 2 and k <= 9");
        assert!(eq.any(&|p| matches!(p, PhysicalPlan::IxScan(ix, _) if matches!(ix.probe, IndexProbe::Point(_)))));
        let mut hash = (*table.inner()).clone();
        hash.indexes[0].index_algorithm = IndexAlgorithm::Hash(spacetimedb_schema::def::HashAlgorithm {
            columns: ColList::new(ColId(0)),
        });
        let hash_db = SchemaViewer {
            schemas: vec![Arc::new(Arc::new(hash).into())],
        };
        assert!(!plan_for(&hash_db, "k >= 0 and k < 64").any(&|p| matches!(p, PhysicalPlan::IxScan(..))));
    }

    #[test]
    fn composite_integer_prefix_bounds_follow_declared_order() {
        use std::ops::Bound::Included;
        let table = schema(
            TableId(1),
            "t",
            &[
                ("suffix", AlgebraicType::U64),
                ("x", AlgebraicType::I32),
                ("z", AlgebraicType::I32),
            ],
            &[&[1, 2, 0]],
            &[],
            None,
        );
        let plan_for = |table, predicate| {
            let db = SchemaViewer {
                schemas: vec![Arc::new(table)],
            };
            compile_select(parse_and_type_sub(&format!("select * from t where {predicate}"), &db).unwrap())
                .optimize()
                .unwrap()
        };
        let key = |z: i32, suffix: u64| {
            Included(value(AlgebraicValue::product(vec![
                (-1i32).into(),
                z.into(),
                suffix.into(),
            ])))
        };
        let prefix = plan_for(table.clone(), "z = -2 and x = -1");
        let PhysicalPlan::IxScan(ix, _) = prefix.physical_plan() else {
            panic!("{prefix:?}")
        };
        assert_eq!(ix.probe, IndexProbe::Range(key(-2, 0), key(-2, u64::MAX)));
        let strip = plan_for(table.clone(), "x = -1 and z > -2 and z <= 5");
        let PhysicalPlan::Filter(input, _) = strip.physical_plan() else {
            panic!("{strip:?}")
        };
        let PhysicalPlan::IxScan(ix, _) = &**input else {
            panic!("{input:?}")
        };
        assert_eq!(ix.probe, IndexProbe::Range(key(-2, 0), key(5, u64::MAX)));
        for pred in ["z = 2", "x = -1 or z = 2", "x = -1 and z > 5 and z < -2"] {
            assert!(
                !plan_for(table.clone(), pred).any(&|p| matches!(p, PhysicalPlan::IxScan(..))),
                "{pred}"
            );
        }
        let full = plan_for(table.clone(), "suffix = 42 and x = -1 and z = -2");
        assert!(
            matches!(full.physical_plan(), PhysicalPlan::IxScan(ix, _) if matches!(ix.probe, IndexProbe::Point(_)))
        );
        let mut hash = (*table.inner()).clone();
        hash.indexes[0].index_algorithm = IndexAlgorithm::Hash(spacetimedb_schema::def::HashAlgorithm {
            columns: [ColId(1), ColId(2), ColId(0)].into_iter().collect(),
        });
        assert!(!plan_for(Arc::new(hash).into(), "x = -1").any(&|p| matches!(p, PhysicalPlan::IxScan(..))));
    }

    #[test]
    fn unique_exact_key_wins_over_wider_nonunique_key() {
        let table = schema(
            TableId(1),
            "t",
            &[
                ("a", AlgebraicType::U8),
                ("b", AlgebraicType::U8),
                ("id", AlgebraicType::U64),
            ],
            &[&[0, 1], &[2]],
            &[&[2]],
            None,
        );
        let db = SchemaViewer {
            schemas: vec![Arc::new(table)],
        };
        let plan = compile_select(parse_and_type_sub("select * from t where a = 5 and b = 3 and id = 7", &db).unwrap())
            .optimize()
            .unwrap();
        let PhysicalPlan::Filter(scan, _) = plan.physical_plan() else {
            panic!("{plan:?}")
        };
        let PhysicalPlan::IxScan(ix, _) = &**scan else {
            panic!("{scan:?}")
        };
        assert_eq!(ix.probe, IndexProbe::Point(value(7u64.into())));
    }

    /// Test single and multi-column index selections
    #[test]
    fn index_scans() {
        let t_id = TableId(1);

        let t = Arc::new(schema(
            t_id,
            "t",
            &[
                ("w", AlgebraicType::U8),
                ("x", AlgebraicType::U8),
                ("y", AlgebraicType::U8),
                ("z", AlgebraicType::U8),
            ],
            &[&[1], &[2, 3], &[1, 2, 3]],
            &[],
            None,
        ));

        let db = SchemaViewer {
            schemas: vec![t.clone()],
        };

        let plan_for = |predicate| {
            let sql = format!("select * from t where {predicate}");
            compile_select(parse_and_type_sub(&sql, &db).unwrap())
                .optimize()
                .unwrap()
        };
        let or = plan_for("(x = 3 or (1 = x or x = 3)) and w > 0");
        let PhysicalPlan::Filter(input, _) = or.physical_plan() else {
            panic!("expected to retain the residual filter: {or:?}");
        };
        assert!(
            matches!(&**input, PhysicalPlan::IxScan(IxScan { probe: IndexProbe::Points(keys), .. }, _)
            if **keys == [AlgebraicValue::U8(1), AlgebraicValue::U8(3)])
        );
        for fallback in ["x = 1 or w = 1", "x = 1 or x > 3", "y = 1 or y = 3"] {
            assert!(!plan_for(fallback).any(&|op| matches!(op, PhysicalPlan::IxScan(..))));
        }

        let sql = "select * from t where x = 3 and y = 4 and z = 5";
        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        // Select index on (x, y, z)
        match pp {
            ProjectPlan::None(PhysicalPlan::IxScan(IxScan { schema, probe, .. }, _)) => {
                assert_eq!(schema.table_id, t_id);
                assert_eq!(
                    probe,
                    IndexProbe::Point(product(vec![
                        AlgebraicValue::U8(3),
                        AlgebraicValue::U8(4),
                        AlgebraicValue::U8(5),
                    ]))
                );
            }
            proj => panic!("unexpected plan: {proj:#?}"),
        };

        // Test permutations of the same query
        let sql = "select * from t where z = 5 and y = 4 and x = 3";
        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        match pp {
            ProjectPlan::None(PhysicalPlan::IxScan(IxScan { schema, probe, .. }, _)) => {
                assert_eq!(schema.table_id, t_id);
                assert_eq!(
                    probe,
                    IndexProbe::Point(product(vec![
                        AlgebraicValue::U8(3),
                        AlgebraicValue::U8(4),
                        AlgebraicValue::U8(5),
                    ]))
                );
            }
            proj => panic!("unexpected plan: {proj:#?}"),
        };

        let sql = "select * from t where x = 3 and y = 4";
        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        // Select index on x
        let plan = match pp {
            ProjectPlan::None(PhysicalPlan::Filter(input, PhysicalExpr::BinOp(BinOp::Eq, field, value))) => {
                assert!(matches!(*field, PhysicalExpr::Field(TupleField { field_pos: 2, .. })));
                assert!(matches!(*value, PhysicalExpr::Value(AlgebraicValue::U8(4))));
                *input
            }
            proj => panic!("unexpected plan: {proj:#?}"),
        };

        match plan {
            PhysicalPlan::IxScan(IxScan { schema, probe, .. }, _) => {
                assert_eq!(schema.table_id, t_id);
                assert_eq!(probe, IndexProbe::Point(value(AlgebraicValue::U8(3))));
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };

        let sql = "select * from t where w = 5 and x = 4";
        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        // Select index on x
        let plan = match pp {
            ProjectPlan::None(PhysicalPlan::Filter(input, PhysicalExpr::BinOp(BinOp::Eq, field, value))) => {
                assert!(matches!(*field, PhysicalExpr::Field(TupleField { field_pos: 0, .. })));
                assert!(matches!(*value, PhysicalExpr::Value(AlgebraicValue::U8(5))));
                *input
            }
            proj => panic!("unexpected plan: {proj:#?}"),
        };

        match plan {
            PhysicalPlan::IxScan(IxScan { schema, probe, .. }, _) => {
                assert_eq!(schema.table_id, t_id);
                assert_eq!(probe, IndexProbe::Point(value(AlgebraicValue::U8(4))));
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };

        let sql = "select * from t where y = 1";
        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        // Seek the y prefix of (y, z), including both extremes of z.
        match pp {
            ProjectPlan::None(PhysicalPlan::IxScan(IxScan { probe, .. }, _)) => {
                let bound =
                    |z: u8| std::ops::Bound::Included(value(AlgebraicValue::product(vec![1u8.into(), z.into()])));
                assert_eq!(probe, IndexProbe::Range(bound(0), bound(u8::MAX)));
            }
            proj => panic!("unexpected plan: {proj:#?}"),
        };

        // Select index on [y, z]
        let sql = "select * from t where y = 1 and z = 2";
        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        match pp {
            ProjectPlan::None(PhysicalPlan::IxScan(IxScan { schema, probe, .. }, _)) => {
                assert_eq!(schema.table_id, t_id);
                assert_eq!(
                    probe,
                    IndexProbe::Point(product(vec![AlgebraicValue::U8(1), AlgebraicValue::U8(2)]))
                );
            }
            proj => panic!("unexpected plan: {proj:#?}"),
        };

        // Check permutations of the same query
        let sql = "select * from t where z = 2 and y = 1";
        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        match pp {
            ProjectPlan::None(PhysicalPlan::IxScan(IxScan { schema, probe, .. }, _)) => {
                assert_eq!(schema.table_id, t_id);
                assert_eq!(
                    probe,
                    IndexProbe::Point(product(vec![AlgebraicValue::U8(1), AlgebraicValue::U8(2)]))
                );
            }
            proj => panic!("unexpected plan: {proj:#?}"),
        };

        // Select index on (y, z) and filter on (w)
        let sql = "select * from t where w = 1 and y = 2 and z = 3";
        let lp = parse_and_type_sub(sql, &db).unwrap();
        let pp = compile_select(lp).optimize().unwrap();

        let plan = match pp {
            ProjectPlan::None(PhysicalPlan::Filter(input, PhysicalExpr::BinOp(BinOp::Eq, field, value))) => {
                assert!(matches!(*field, PhysicalExpr::Field(TupleField { field_pos: 0, .. })));
                assert!(matches!(*value, PhysicalExpr::Value(AlgebraicValue::U8(1))));
                *input
            }
            proj => panic!("unexpected plan: {proj:#?}"),
        };

        match plan {
            PhysicalPlan::IxScan(IxScan { schema, probe, .. }, _) => {
                assert_eq!(schema.table_id, t_id);
                assert_eq!(
                    probe,
                    IndexProbe::Point(product(vec![AlgebraicValue::U8(2), AlgebraicValue::U8(3)]))
                );
            }
            plan => panic!("unexpected plan: {plan:#?}"),
        };
    }

    #[test]
    fn compound_disjunction_index_selection() {
        let db = SchemaViewer {
            schemas: vec![Arc::new(schema(
                TableId(1),
                "t",
                &[
                    ("a", AlgebraicType::String),
                    ("b", AlgebraicType::U8),
                    ("id", AlgebraicType::U64),
                ],
                &[&[0, 1], &[2]],
                &[&[2]],
                None,
            ))],
        };
        let plan_for = |pred| {
            let sql = format!("select * from t where {pred}");
            compile_select(parse_and_type_sub(&sql, &db).unwrap())
                .optimize()
                .unwrap()
        };
        let exact = plan_for("(a = 'one' and b = 1) or (b = 2 and a = 'two') or (b = 1 and a = 'one')");
        assert!(matches!(exact.physical_plan(), PhysicalPlan::IxScan(ix, _)
            if matches!(&ix.probe, IndexProbe::Points(keys) if keys.len() == 2)));
        let residual = plan_for("(a = 'one' and b = 1 and id = 8) or (a = 'two' and b = 2 and id = 9)");
        assert!(
            matches!(residual.physical_plan(), PhysicalPlan::Filter(scan, _) if matches!(
            &**scan, PhysicalPlan::IxScan(ix, _) if matches!(&ix.probe, IndexProbe::Points(keys)
                if **keys == [AlgebraicValue::U64(8), AlgebraicValue::U64(9)])))
        );
        let incomplete = plan_for("(a = 'one' and id = 8) or b = 2");
        assert!(!incomplete.any(&|op| matches!(op, PhysicalPlan::IxScan(..))));
    }

    #[test]
    fn limit() {
        let t_id = TableId(1);

        let t = Arc::new(schema(
            t_id,
            "t",
            &[("x", AlgebraicType::U8), ("y", AlgebraicType::U8)],
            &[&[0]],
            &[],
            None,
        ));

        let db = SchemaViewer {
            schemas: vec![t.clone()],
        };

        let compile = |sql| {
            let stmt = parse_and_type_sql(sql, &db, &AuthCtx::for_testing()).unwrap();
            let Statement::Select(select) = stmt else {
                unreachable!()
            };
            compile_select_list(select).optimize().unwrap()
        };

        let plan = compile("select * from t limit 5");

        let ProjectListPlan::Name(mut plans) = plan else {
            panic!("expected a qualified wildcard projection {{table_name}}.*")
        };

        assert_eq!(plans.len(), 1);
        assert!(matches!(
            plans.pop().unwrap(),
            ProjectPlan::None(PhysicalPlan::TableScan(TableScan { limit: Some(5), .. }, _))
        ));

        let plan = compile("select * from t where x = 1 limit 5");

        let ProjectListPlan::Name(mut plans) = plan else {
            panic!("expected a qualified wildcard projection {{table_name}}.*")
        };

        assert_eq!(plans.len(), 1);
        assert!(matches!(
            plans.pop().unwrap(),
            ProjectPlan::None(PhysicalPlan::IxScan(IxScan { limit: Some(5), .. }, _))
        ));

        let plan = compile("select * from t where y = 1 limit 5");

        let ProjectListPlan::Limit(plan, 5) = plan else {
            panic!("expected an outer LIMIT")
        };

        assert!(plan.plan_iter().any(|plan| plan.has_filter()));
        assert!(plan.plan_iter().any(|plan| plan.has_table_scan(None)));
    }
}
