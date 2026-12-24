use crate::backend;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Verb {
    Select,
    Insert,
    Update,
    Delete,
    Set,
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Side {
    Inner,
    Left,
    Right,
    Full,
    Lateral,
    Outer,
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Clause {
    Join(Side),
    From,
    Using,
    Conflict,
    Nothing,
    Change,
    Filter,
    Group,
    Having,
    Order,
    Limit,
    Offset,
    Lock(&'static str),
    Wait(&'static str),
    Set(&'static str),
    Return,
}

pub(super) struct Step<'a> {
    pub(super) call: &'a syn::ExprMethodCall,
    pub(super) clause: Clause,
}

impl<'a> Step<'a> {
    pub(super) fn arg(&self) -> syn::Result<&'a syn::Expr> {
        use crate::ext::one;
        one(&self.call.args, self.call)
    }
}

pub(super) fn chain<'a>(
    dialect: backend::Dialect,
    mut verb: Verb,
    calls: Vec<&'a syn::ExprMethodCall>,
    distinct: bool,
) -> syn::Result<Vec<Step<'a>>> {
    use crate::ext::reject;
    use Clause::{
        Change, Conflict, Filter, From, Group, Having, Join, Limit, Lock, Nothing, Offset, Order,
        Return, Set, Using, Wait,
    };
    let pg = dialect.is_pg();
    let mut rank = 0;
    let mut previous = None;
    let mut grouped = distinct;
    let mut steps = Vec::with_capacity(calls.len());
    for call in calls.into_iter().rev() {
        use crate::ext;
        let id = &call.method;
        let name = ext::name(id);
        let (clause, next, allowed) = match name.as_str() {
            "join" => (Join(Side::Inner), 1, verb == Verb::Select),
            "left_join" => (Join(Side::Left), 1, verb == Verb::Select),
            "right_join" => (Join(Side::Right), 1, verb == Verb::Select),
            "full_join" => (Join(Side::Full), 1, verb == Verb::Select),
            "join_lateral" => (Join(Side::Lateral), 1, pg && verb == Verb::Select),
            "left_join_lateral" => (Join(Side::Outer), 1, pg && verb == Verb::Select),
            "from" => (From, 1, verb == Verb::Update),
            "using" => (Using, 1, pg && verb == Verb::Delete),
            "on_conflict" => (Conflict, 1, verb == Verb::Insert),
            "do_nothing" => (Nothing, 2, previous == Some(Conflict)),
            "do_update" => (Change, 2, previous == Some(Conflict)),
            "filter" => (
                Filter,
                3,
                matches!(verb, Verb::Select | Verb::Update | Verb::Delete)
                    || verb == Verb::Insert && matches!(previous, Some(Change | Filter)),
            ),
            "group_by" => (Group, 4, verb == Verb::Select),
            "having" => (Having, 5, verb == Verb::Select),
            "order_by" => (Order, 6, matches!(verb, Verb::Select | Verb::Set)),
            "limit" => (Limit, 7, matches!(verb, Verb::Select | Verb::Set)),
            "offset" => (Offset, 8, matches!(verb, Verb::Select | Verb::Set)),
            "for_update" => (
                Lock(" FOR UPDATE"),
                9,
                pg && verb == Verb::Select && !grouped,
            ),
            "for_share" => (
                Lock(" FOR SHARE"),
                9,
                pg && verb == Verb::Select && !grouped,
            ),
            "skip_locked" => (Wait(" SKIP LOCKED"), 10, matches!(previous, Some(Lock(_)))),
            "nowait" => (Wait(" NOWAIT"), 10, matches!(previous, Some(Lock(_)))),
            "union" => (Set(" UNION "), 11, verb == Verb::Select),
            "union_all" => (Set(" UNION ALL "), 11, verb == Verb::Select),
            "intersect" => (Set(" INTERSECT "), 11, verb == Verb::Select),
            "except" => (Set(" EXCEPT "), 11, verb == Verb::Select),
            "intersect_all" => (Set(" INTERSECT ALL "), 11, pg && verb == Verb::Select),
            "except_all" => (Set(" EXCEPT ALL "), 11, pg && verb == Verb::Select),
            "returning" => (
                Return,
                12,
                matches!(verb, Verb::Insert | Verb::Update | Verb::Delete),
            ),
            _ => {
                return reject(id, &format!("SQL has no clause {name} after the verb"));
            }
        };
        if previous == Some(Conflict) && !matches!(clause, Nothing | Change) {
            return reject(
                id,
                "on_conflict must be followed by do_nothing or do_update",
            );
        }
        if !allowed {
            let reason = match clause {
                Order | Limit | Offset if matches!(verb, Verb::Update | Verb::Delete) => {
                    "put order_by and limit in filter(|t| t.id == Model::select(|m| m.id).order_by(..).limit(1))"
                }
                Wait(_) => "put skip_locked or nowait immediately after for_update or for_share",
                Lock(_) if !pg => "SQLite has no row locks, use begin().immediate()",
                Lock(_) => {
                    "PostgreSQL locks no rows of a select with distinct, group_by or a union"
                }
                Nothing | Change => "put do_nothing or do_update immediately after on_conflict",
                Conflict => "on_conflict belongs after insert",
                Filter => "filter follows select, update, delete or do_update",
                Return => "returning ends insert, update or delete",
                From => "from belongs immediately after update",
                Using => "using belongs immediately after PostgreSQL delete",
                Join(Side::Lateral | Side::Outer) if !pg => {
                    "SQLite has no LATERAL, use a join or a subquery"
                }
                Set(_) if !pg && matches!(name.as_str(), "except_all" | "intersect_all") => {
                    "SQLite supports only except and intersect without ALL"
                }
                _ => "this clause belongs to a select before any set operation",
            };
            return reject(id, reason);
        }
        if next < rank || next == rank && !matches!(clause, Join(_) | Filter) {
            return reject(
                id,
                &format!(
                    "place {name} once in SQL order: joins/from/using, filter, group_by, having, order_by, limit, offset, lock, returning"
                ),
            );
        }
        if call.turbofish.is_some() && !matches!(clause, Join(_) | From | Using) {
            return reject(id, "only join, from and using take a model type");
        }
        if !call.args.is_empty() && matches!(clause, Lock(_) | Wait(_) | Nothing) {
            return reject(id, "this clause takes no arguments");
        }
        grouped |= matches!(clause, Group | Having);
        if matches!(clause, Set(_)) {
            verb = Verb::Set;
            rank = 0;
        } else {
            rank = next;
        }
        steps.push(Step { call, clause });
        previous = Some(clause);
    }
    if let Some(Step {
        clause: Conflict,
        call,
    }) = steps.last()
    {
        return reject(
            &call.method,
            "follow on_conflict with do_nothing or do_update",
        );
    }
    Ok(steps)
}
